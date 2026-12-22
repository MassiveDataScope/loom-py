"""The invocation scope: the stores one invocation enlisted, and who may touch them.

One :class:`InvocationScope` lives as long as one top-level invocation (an
HTTP request, a job, a message). It is published in a single ``ContextVar``
and holds:

- the task that owns it, the only one allowed to touch its participants;
- its :class:`~loom.core.stores.uow.coordinator.Coordinator`, which enlists stores
  and ends them together;
- the participants, one per store, in enlistment order;
- a stack of :class:`Frame`, one per execution, naming the stores that
  execution uses.

Every access to a participant goes through one checkpoint,
:meth:`InvocationScope.participant_for`. The scope never commits: the
:class:`~loom.core.stores.uow.coordinator.Coordinator` does, and the caller turns its
:class:`~loom.core.stores.uow.coordinator.InvocationOutcome` into the invocation's
error with :meth:`~loom.core.stores.uow.coordinator.InvocationOutcome.exception_to_raise`.

Example::

    coordinator = OrderedCommits({DEFAULT_STORE: factory})
    async with InvocationScope.transaction(coordinator, Frame(DEFAULT_STORE)) as scope:
        ...
    await scope.actions_to_run.drain(committed=True)
"""

from __future__ import annotations

import asyncio
import inspect
import itertools
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast

from loom.core.errors import (
    ForeignSessionError,
    InternalError,
    NestedIdentityMismatch,
    ScopeOwnershipError,
    UndeclaredStoreWrite,
    UnitOfWorkInsideScope,
)
from loom.core.execution import ExecutionContext
from loom.core.identity import ANONYMOUS, Identity, IdentityContext
from loom.core.stores.catalog import StoreKey
from loom.core.stores.uow.abc import UnitOfWork
from loom.core.stores.uow.coordinator import (
    Coordinator,
    InvocationOutcome,
    OrderedCommits,
    Participant,
    RolledBack,
    StoreOutcome,
    Uncertain,
)

if TYPE_CHECKING:
    from loom.core.engine.post_commit import PostCommitChannel
    from loom.core.stores.repository.mutation import MutationEvent

    _Finish = Callable[["InvocationScope", BaseException | None], Awaitable[InvocationOutcome]]


@dataclass(frozen=True, slots=True)
class Frame:
    """The stores one execution uses.

    Attributes:
        primary: The store the execution writes to; ``None`` for a read-only
            execution, which may write to none.
        joined: Further stores it may write to (``Joined[...]``).
        stores: The primary store, then the joined stores in name order.
    """

    primary: StoreKey | None
    joined: frozenset[StoreKey] = frozenset()
    stores: tuple[StoreKey, ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        stores = (
            () if self.primary is None else (self.primary, *sorted(self.joined - {self.primary}))
        )
        object.__setattr__(self, "stores", stores)


@dataclass(eq=False)
class InvocationScope:
    """The participants of one invocation and the task that owns them.

    Satisfies :class:`~loom.core.stores.uow.coordinator.ParticipantScope`.

    Attributes:
        owner_task: The only task allowed to touch the participants.
        coordinator: Enlists stores and ends them together.
        closed: Set once the coordinator has ended every participant.
        participants: Participants by store, in enlistment order.
        frames: One frame per execution running in the scope, innermost last.
        outcome: Set by the coordinator when it ends the participants.
        identity: The ambient identity when the scope opened; an execution
            joining it must run as this identity.
        post_commit: The channel its owner bound, holding the actions no
            store holds; while set, the others wait in :attr:`store_channels`
            for :meth:`settle_post_commit`.
        store_channels: The post-commit actions, by the stores they depend on.
        actions_to_run: The post-commit actions the stores' outcomes let run,
            set by :meth:`settle_post_commit`.
        read_only: Whether a read-only execution opened it: nothing run in it
            may write.
        mutations: What the repositories wrote in it, once ``@transactional``
            set it to collect them for its hooks.
        opened_over: The ambient scope owned elsewhere when a read-only
            invocation opens. That scope still answers for its stores.
    """

    owner_task: asyncio.Task[Any] | None
    coordinator: Coordinator
    closed: bool = False
    participants: dict[StoreKey, Participant] = field(default_factory=dict)
    frames: list[Frame] = field(default_factory=list)
    outcome: InvocationOutcome | None = None
    identity: Identity = ANONYMOUS
    post_commit: PostCommitChannel | None = None
    store_channels: dict[frozenset[StoreKey], PostCommitChannel] = field(default_factory=dict)
    actions_to_run: PostCommitChannel | None = None
    read_only: bool = False
    mutations: list[MutationEvent] | None = None
    opened_over: InvocationScope | None = None
    _writes: itertools.count[int] = field(default_factory=itertools.count, init=False, repr=False)

    @classmethod
    def find_current(cls) -> InvocationScope | None:
        """Return the invocation scope published in this context, closed or not, or ``None``."""
        return _scope.get()

    @classmethod
    def find_participant(cls, key: StoreKey, owner: object, *, write: bool) -> Participant | None:
        """Return the participant of ``key`` in the scope published here, through its checkpoint.

        Args:
            key: Store the repository belongs to.
            owner: The repository's session manager or client.
            write: Whether the repository is about to write.

        Returns:
            The participant, or ``None`` without a scope or when ``key`` is not
            enlisted: the repository then uses a session per call.

        Raises:
            ScopeOwnershipError: See :meth:`InvocationScope.participant_for`.
            ForeignSessionError: See :meth:`InvocationScope.participant_for`.
            UndeclaredStoreWrite: See :meth:`InvocationScope.participant_for`.
        """
        scope = _scope.get()
        return None if scope is None else scope.participant_for(key, owner, write=write)

    @classmethod
    def find_handle(cls, key: StoreKey, owner: object, *, write: bool) -> object | None:
        """Return the session the participant of ``key`` holds, through the checkpoint.

        What a backend's repositories join; each backend narrows it to its own
        session type once.

        Args:
            key: Store the repository belongs to.
            owner: The repository's session manager or client.
            write: Whether the repository is about to write.

        Returns:
            The session, or ``None`` when :meth:`find_participant` returns
            none or the participant holds no session.

        Raises:
            ScopeOwnershipError: See :meth:`InvocationScope.participant_for`.
            ForeignSessionError: See :meth:`InvocationScope.participant_for`.
            UndeclaredStoreWrite: See :meth:`InvocationScope.participant_for`.
        """
        participant = cls.find_participant(key, owner, write=write)
        return None if participant is None else participant.handle

    @classmethod
    def refuse_write_under_read_only(cls, what: str) -> None:
        """Refuse ``what``, which writes, while a read-only execution runs in this context.

        Raises:
            UndeclaredStoreWrite: When the published scope was opened by a
                read-only execution, or one runs in it now, in any task.
        """
        scope = _scope.get()
        if scope is not None:
            scope.require_writable(what)

    @classmethod
    @contextmanager
    def suspended(cls) -> Generator[None]:
        """Publish no scope for the block: what runs in it uses a session per call."""
        token = _scope.set(None)
        try:
            yield
        finally:
            _scope.reset(token)

    def require_owner(self) -> None:
        """Check that the caller may touch this scope's participants.

        Raises:
            ScopeOwnershipError: From a thread with no running event loop, once
                the scope is closed, when it has no owner task, or from a task
                other than the owner.
        """
        problem = self._ownership_problem()
        if problem is not None:
            raise ScopeOwnershipError(problem)

    def is_owned_here(self) -> bool:
        """Whether the caller may touch this scope's participants (:meth:`require_owner` passes)."""
        return self._ownership_problem() is None

    @asynccontextmanager
    async def holding(self, participant: Participant) -> AsyncGenerator[None]:
        """Register a participant under a read-only frame until the block exits.

        The participant's store joins its session for the block. The caller
        begins and ends the session. Other participants and the invocation's
        outcome are unaffected.

        Raises:
            ScopeOwnershipError: When the caller cannot touch this scope.
            ForeignSessionError: When the store already has a participant.
                The existing participant stays registered.
        """
        key = participant.key
        async with self.frame(Frame(None)):
            existing = self.participants.get(key)
            if existing is not None:
                raise ForeignSessionError.between(
                    ForeignSessionError.side(key, participant.physical.target),
                    ForeignSessionError.side(key, existing.physical.target),
                )
            self.participants[key] = participant
            try:
                yield
            finally:
                del self.participants[key]

    @classmethod
    @asynccontextmanager
    async def open(
        cls, coordinator: Coordinator, *, read_only: bool = False
    ) -> AsyncGenerator[InvocationScope]:
        """Open and publish a scope owned by the current task, as its ambient identity.

        On exit the coordinator ends the participants the caller has not ended,
        with the exception that left the block if any, and the scope is
        unpublished. Neither re-raises that exception here: it propagates.

        A read-only invocation opened over a scope owned elsewhere still reads
        through that scope's checkpoint for stores it holds.

        Args:
            coordinator: Enlists the stores of the invocation and ends them.

        Raises:
            asyncio.CancelledError: If ending the participants was interrupted.
        """
        ambient = cls.find_current()
        scope = cls(
            owner_task=asyncio.current_task(),
            coordinator=coordinator,
            identity=IdentityContext.current().effective,
            read_only=read_only,
            opened_over=ambient
            if read_only and ambient is not None and not ambient.is_owned_here()
            else None,
        )
        token = _scope.set(scope)
        try:
            try:
                yield scope
            except BaseException as exc:
                await scope.finish_if_open(exc)
                raise
            await scope.finish_if_open(None)
        finally:
            _scope.reset(token)

    @classmethod
    def transaction(
        cls, coordinator: Coordinator, frame: Frame, *, finish: _Finish | None = None
    ) -> AbstractAsyncContextManager[InvocationScope]:
        """Run the block as an invocation that commits its stores on exit, or rolls them back.

        The block runs under ``frame`` with a post-commit channel of its own
        bound. Once the stores have ended, :attr:`actions_to_run` holds the
        actions their outcomes let run, for the caller to drain.

        If enlisting a store of ``frame`` fails, the block never runs: the
        stores already enlisted end, and the actions they let run are drained
        before the failure is raised.

        Args:
            coordinator: Enlists the stores of the invocation and ends them.
            frame: The stores the block uses.
            finish: Ends the stores; ``coordinator.finish`` when omitted.

        Raises:
            UnitOfWorkInsideScope: When an invocation scope is already open.
            StoresNotCommittedError: When the commit's result is unknown.
            Exception: What the block raised, or else what ending the stores
                failed with.
        """
        return _Transaction(coordinator, frame, coordinator.finish if finish is None else finish)

    @classmethod
    @asynccontextmanager
    async def owned_or_read_only(cls) -> AsyncGenerator[InvocationScope]:
        """Yield the open scope this task owns, or open a read-only invocation.

        The new invocation remembers the ambient scope so its owner keeps
        ownership of the stores it holds.
        """
        scope = cls.find_current()
        if scope is not None and scope.is_owned_here():
            yield scope
            return
        async with cls.open(OrderedCommits({}), read_only=True) as own:
            yield own

    @staticmethod
    def holds_a_session() -> bool:
        """Whether this task owns an open scope whose participant holds a session.

        Custom query code may need to re-enter that session and see state
        private to it. This includes a writer's transaction and a session held
        by a decorated read.
        """
        scope = InvocationScope.find_current()
        return (
            scope is not None
            and scope.is_owned_here()
            and any(participant.handle is not None for participant in scope.participants.values())
        )

    async def finish_if_open(self, error: BaseException | None) -> None:
        """End participants the owner has not already settled."""
        if not self.participants:
            self.closed = True
        elif not self.closed:
            await self.coordinator.finish(self, error)

    @staticmethod
    def refuse_inside_open_scope(unit_of_work: object) -> None:
        """Refuse to enter ``unit_of_work`` inside an open invocation scope.

        A closed scope is not refused: a task that outlived its use case still
        sees it, and may open a transaction of its own.

        Args:
            unit_of_work: The unit of work being entered.

        Raises:
            UnitOfWorkInsideScope: When the scope published in this context is
                still open.
        """
        scope = _scope.get()
        if scope is not None and not scope.closed:
            raise UnitOfWorkInsideScope.entering(unit_of_work)

    def require_enlisted(self, key: StoreKey, owner: object) -> None:
        """Check that the current execution can write through an enlisted participant."""
        self.require_owner()
        if (self.frames or key in self.participants) and self.participant_for(
            key, owner, write=True
        ) is not None:
            return
        enlisted = ", ".join(self.participants)
        raise UndeclaredStoreWrite(
            f"{ForeignSessionError.side(key, _described(owner))} cannot join this invocation, "
            + (f"which enlisted only store {enlisted}" if enlisted else "with no store enlisted")
        )

    def require_writable(self, what: str) -> None:
        """Refuse a write while a read-only invocation or frame runs."""
        if self.read_only or (self.frames and self.frames[-1].primary is None):
            raise UndeclaredStoreWrite(f"{what} is refused: the enclosing execution is read-only")

    def refuse_other_identity(self, use_case: str) -> None:
        """Refuse *use_case* running in this writing scope, in its task, as another identity.

        The acting identity is compared with :attr:`identity`, the one the scope opened with.

        Raises:
            NestedIdentityMismatch: When the scope writes, this task owns it
                and the acting identity differs.
        """
        if (
            not self.read_only
            and self.is_owned_here()
            and IdentityContext.current().effective != self.identity
        ):
            raise NestedIdentityMismatch.joining(use_case)

    def _ownership_problem(self) -> str | None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return "the invocation scope was used from a thread without its event loop"
        if self.closed:
            return "the invocation scope is already closed"
        if self.owner_task is None or asyncio.current_task() is not self.owner_task:
            return "the invocation scope was used from a task other than the one that owns it"
        return None

    def participant_for(
        self, key: StoreKey, owner: object, *, write: bool, record: bool = True
    ) -> Participant | None:
        """Return the participant of ``key`` a repository of ``owner`` joins, if any.

        The single checkpoint every access to a participant goes through.
        A read of a store whose participant holds no session (the store is
        not enlisted, or its unit of work is single-phase, such as Mongo with
        ``transactions: false``) returns ``None`` from any task, and the
        repository reads with a session per call. Anything else checks
        ownership. A write must target a store of the innermost frame: a
        write to any other store is refused, because the execution did not
        declare it, and so is any write while no frame is pushed.

        Args:
            key: Store the repository belongs to.
            owner: The repository's session manager or client.
            write: Whether the repository is about to write.
            record: Whether to record the write now; a repository that
                records it once the driver answered passes ``False`` and
                calls :meth:`record_write` then.

        Returns:
            The participant of ``key``, or ``None`` when it is not enlisted
            or, for a read, holds no session.

        Raises:
            ScopeOwnershipError: When the caller may not touch the scope
                (:meth:`require_owner`), including when the scope this read
                opened over holds ``key``.
            ForeignSessionError: When the participant is phased and its
                sessions come from another owner.
            UndeclaredStoreWrite: When a write targets a store outside the
                innermost frame, or no frame is pushed.
        """
        participant = self.participants.get(key)
        if not write and (participant is None or not participant.is_phased):
            if self.opened_over is not None:
                return self.opened_over.participant_for(key, owner, write=False)
            return None
        self.require_owner()
        if participant is not None and not participant.accepts(owner):
            raise ForeignSessionError.between(
                ForeignSessionError.side(key, _described(owner)),
                ForeignSessionError.side(key, participant.physical.target),
            )
        if write:
            self._require_in_frame(key, owner)
            if participant is not None and record:
                self.record_write(participant)
        return participant

    @staticmethod
    def require_local_write() -> None:
        """Check the ownership and write intent of an in-process repository operation."""
        scope = InvocationScope.find_current()
        if scope is not None and not scope.closed:
            scope.require_owner()
            scope.require_writable("an in-process write")

    def collect_mutation(self, build: Callable[[], MutationEvent]) -> None:
        """Build and append an event only when this task owns the enabled collector."""
        if self.mutations is not None and self.is_owned_here():
            self.mutations.append(build())

    def record_write(self, participant: Participant) -> None:
        """Record a write through ``participant`` for the commit order."""
        participant.record_write(next(self._writes))

    def _require_in_frame(self, key: StoreKey, owner: object) -> None:
        if self.frames and key in self.frames[-1].stores:
            return
        written = ForeignSessionError.side(key, _described(owner))
        if not self.frames:
            raise UndeclaredStoreWrite(
                f"a write to {written} is refused: no execution of this invocation is running"
            )
        stores = self.frames[-1].stores
        declared = (
            f"declares only store {', '.join(repr(store) for store in stores)}"
            if stores
            else "is read-only"
        )
        raise UndeclaredStoreWrite(
            f"a write to {written} is refused: the execution running now {declared}; "
            "inject its repository as Joined[...] to write to it"
        )

    def poison(self, keys: Iterable[StoreKey], cause: BaseException) -> None:
        """Forbid the invocation to commit, through the participants of ``keys`` that are enlisted.

        See :meth:`~loom.core.stores.uow.coordinator.Participant.poison`.

        Args:
            keys: Stores whose transaction can no longer be trusted.
            cause: Why; the stores' ``RolledBack`` outcomes carry it.

        Raises:
            ScopeOwnershipError: When the caller may not touch the scope
                (:meth:`require_owner`).
        """
        self.require_owner()
        for key in keys:
            if key in self.participants:
                self.participants[key].poison(cause)

    @property
    def poisoned(self) -> BaseException | None:
        """Why the invocation must not succeed: the first poisoned participant's cause."""
        return next((p.poisoned for p in self.participants.values() if p.poisoned), None)

    def settle_post_commit(self, error: BaseException | None) -> None:
        """Collect in :attr:`actions_to_run` the post-commit actions the stores' outcomes let run.

        Each group of actions runs by the stores it depends on (a cache
        invalidation on its repository's store, a job dispatch on every store
        of the execution that queued it): every lane if all of them
        committed, or wrote without a transaction, in an invocation that
        neither failed nor was poisoned; only the priority lane if one is
        ``Uncertain`` or non-transactional in a failed invocation, since a
        cache invalidation is safe whether or not the write landed; nothing
        if one rolled back, and when the body did not raise, its publish and
        plain actions are logged as never ran. Actions no store holds, on
        :attr:`post_commit`, run only if the whole invocation succeeded.
        What reaches :attr:`post_commit` after this call never runs.

        Args:
            error: The exception the invocation's body raised, or ``None``.
        """
        from loom.core.engine.post_commit import PostCommitChannel

        into = self.actions_to_run = PostCommitChannel()
        outcome, unowned = self.outcome, self.post_commit
        if outcome is None or unowned is None:
            return
        failed = error is not None or self.poisoned is not None
        if not failed and outcome.has_succeeded:
            into.adopt(unowned)
        lanes = {store.key: self._lanes(store, failed=failed) for store in outcome.stores}
        for owners, channel in self.store_channels.items():
            allowed = min(lanes.get(key, _NO_LANE) for key in owners)
            if allowed != _NO_LANE:
                into.adopt(channel, priority_only=allowed == _PRIORITY_LANE)
            elif error is None:
                channel.discard_dispatches(log=True)

    @staticmethod
    def _lanes(store: StoreOutcome, *, failed: bool) -> int:
        """Return which lanes of actions depending on this store may run."""
        if isinstance(store, RolledBack):
            return _NO_LANE
        if failed or isinstance(store, Uncertain):
            return _PRIORITY_LANE
        return _EVERY_LANE

    def owners_of(self, store: StoreKey | None) -> frozenset[StoreKey] | None:
        """Return the stores an action that depends on ``store`` waits for, while this task settles.

        A cache invalidation names ``store`` and waits only while that
        store's participant holds the write in a transaction it can still
        roll back: a write anywhere else is already durable. A job dispatch
        names none and waits on every store of the running execution, its
        primary and ``Joined`` stores.

        Args:
            store: Store the action depends on; ``None`` for the running
                execution's stores.

        Returns:
            Those stores, or ``None`` when no owner settles this scope by
            store (:attr:`post_commit` unset), another task asks, or the
            action need not wait.
        """
        if self.post_commit is None or not self.is_owned_here():
            return None
        if store is not None:
            participant = self.participants.get(store)
            holds = (
                participant is not None and participant.is_transactional and participant.is_phased
            )
            return frozenset((store,)) if holds else None
        owners = frozenset(next((f.stores for f in reversed(self.frames) if f.primary), ()))
        return owners if owners and owners <= self.participants.keys() else None

    @staticmethod
    def store_channel(store: StoreKey | None = None) -> PostCommitChannel | None:
        """Return the channel an action that depends on ``store`` is queued on.

        In an invocation scope that settles its actions by store, owned by this
        task, that is the channel of the stores
        :meth:`~loom.core.stores.uow.scope.InvocationScope.owners_of` names. Anywhere
        else a job dispatch (``store`` omitted) is queued on
        :meth:`~loom.core.engine.post_commit.PostCommitChannel.active_channel`.
        ``None`` means the action runs now, detached:

        - a cache invalidation, whose write is already durable;
        - a job dispatch from a task whose execution ended, acting as the same
          caller, unless a read-only scope that task opened itself runs.

        Args:
            store: Store the action depends on; ``None`` for a job dispatch of
                the running execution.

        Raises:
            UndeclaredStoreWrite: For a job dispatch while a read-only execution runs.
        """
        from loom.core.engine.post_commit import PostCommitChannel

        if store is None:
            if ExecutionContext.has_ended():
                own = _scope.get()
                if own is not None and own.is_owned_here():
                    own.require_writable("a job dispatch")
                return None
            InvocationScope.refuse_write_under_read_only("a job dispatch")
        scope = InvocationScope.find_current()
        owners = None if scope is None else scope.owners_of(store)
        if scope is None or owners is None:
            return PostCommitChannel.active_channel() if store is None else None
        channel = scope.store_channels.get(owners)
        if channel is None:
            channel = scope.store_channels[owners] = PostCommitChannel()
        return channel

    def channels(self) -> list[PostCommitChannel]:
        """Return the channels of :attr:`store_channels`, while this task settles."""
        settles = self.post_commit is not None and self.is_owned_here()
        return list(self.store_channels.values()) if settles else []

    @asynccontextmanager
    async def frame(self, frame: Frame) -> AsyncGenerator[None]:
        """Push ``frame`` for one execution and enlist the stores it names that are not yet.

        Args:
            frame: The stores the execution uses.

        Raises:
            ScopeOwnershipError: When the caller may not touch the scope
                (:meth:`require_owner`).
        """
        self.require_owner()
        self.frames.append(frame)
        try:
            for key in frame.stores:
                await self.coordinator.enlist(self, key)
            yield
        finally:
            self.frames.pop()


_NO_LANE, _PRIORITY_LANE, _EVERY_LANE = 0, 1, 2


def _described(owner: object) -> str:
    """Name ``owner`` for an error: its credential-free ``target``, else only its type.

    ``target`` counts only as a ``str`` property declared on the owner's
    class, looked up without calling ``__getattr__``: a pymongo client answers
    any attribute name with a database whose repr prints the client's options,
    passwords included.
    """
    if isinstance(inspect.getattr_static(type(owner), "target", None), property):
        target = getattr(owner, "target")  # noqa: B009
        if isinstance(target, str):
            return target
    return f"another {type(owner).__qualname__}"


_scope: ContextVar[InvocationScope | None] = ContextVar("loom_invocation_scope", default=None)


class _Transaction:
    """The invocation :meth:`InvocationScope.transaction` runs; entered once."""

    def __init__(self, coordinator: Coordinator, frame: Frame, finish: _Finish) -> None:
        self._coordinator = coordinator
        self._frame = frame
        self._finish = finish
        self._token: Token[PostCommitChannel | None] | None = None
        self._opened: AbstractAsyncContextManager[InvocationScope] | None = None
        self._framed: AbstractAsyncContextManager[None] | None = None
        self._scope: InvocationScope | None = None

    async def __aenter__(self) -> InvocationScope:
        from loom.core.engine.post_commit import PostCommitChannel

        InvocationScope.refuse_inside_open_scope(self._coordinator)
        self._token = PostCommitChannel.bind_channel(PostCommitChannel())
        opened = InvocationScope.open(self._coordinator)
        try:
            scope = await opened.__aenter__()
        except BaseException:
            self._unbind()
            raise
        self._opened, self._scope = opened, scope
        scope.post_commit = PostCommitChannel.active_channel()
        framed = scope.frame(self._frame)
        try:
            await framed.__aenter__()
        except BaseException as exc:  # NOSONAR S5754
            entry_error = exc
        else:
            self._framed = framed
            return scope
        try:
            failure = await self._end(entry_error)
        finally:
            if scope.actions_to_run is not None:
                await scope.actions_to_run.drain_after_failure()
        raise entry_error if failure is None else failure

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        error = exc_val
        framed, self._framed = self._framed, None
        if framed is not None:
            try:
                await framed.__aexit__(exc_type, exc_val, exc_tb)
            except BaseException as exc:  # NOSONAR S5754
                error = exc
        failure = await self._end(error)
        if failure is None or failure is exc_val:
            return False
        raise failure

    async def _end(self, error: BaseException | None) -> BaseException | None:
        scope, opened = cast("InvocationScope", self._scope), self._opened
        if opened is None:
            raise InternalError("A scope ends only after it was opened.")
        try:
            try:
                outcome = await self._finish(scope, error)
            finally:
                scope.settle_post_commit(error)
        except BaseException as exc:  # NOSONAR S5754
            await opened.__aexit__(type(exc), exc, exc.__traceback__)
            raise
        finally:
            self._unbind()
        await opened.__aexit__(None, None, None)
        return outcome.exception_to_raise(error if error is not None else scope.poisoned)

    def _unbind(self) -> None:
        from loom.core.engine.post_commit import PostCommitChannel

        token, self._token = self._token, None
        if token is not None:
            PostCommitChannel.reset_channel(token)


class TransactionalUnitOfWork:
    """Base of a phased unit of work that can roll back, entered by hand as a transaction.

    ``async with uow:`` runs the block as an invocation of the unit of work's
    store alone (:meth:`InvocationScope.transaction`): on exit it commits, or
    rolls back if the block raised, then runs the post-commit actions the
    block queued, a nested use case's included.

    The subclass implements
    :class:`~loom.core.stores.uow.coordinator.PhasedUnitOfWork` and sets
    :attr:`store`.
    """

    is_transactional: ClassVar[bool] = True
    is_phased: ClassVar[bool] = True
    store: StoreKey
    _transaction: AbstractAsyncContextManager[InvocationScope] | None = None
    _scope: InvocationScope | None = None

    async def __aenter__(self) -> Self:
        """Begin the transaction of this unit of work.

        Raises:
            UnitOfWorkInsideScope: Inside an open invocation scope, where this
                transaction would commit on its own, outside the invocation.
        """
        InvocationScope.refuse_inside_open_scope(self)
        coordinator = OrderedCommits.from_unit_of_work(self.store, cast("UnitOfWork", self))
        transaction = InvocationScope.transaction(coordinator, Frame(self.store))
        self._scope = await transaction.__aenter__()
        self._transaction = transaction
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Commit on a clean exit, roll back otherwise, then run the post-commit actions.

        Raises:
            StoresNotCommittedError: When the commit's result is unknown.
            PostCommitError: When a post-commit action failed after the commit.
            Exception: What the commit failed with, when the block did not raise.
        """
        transaction, self._transaction = self._transaction, None
        scope, self._scope = self._scope, None
        if transaction is None or scope is None:
            return
        traceback = exc_tb if isinstance(exc_tb, TracebackType) else None
        failed = True
        try:
            await transaction.__aexit__(exc_type, exc_val, traceback)
            failed = exc_val is not None
        finally:
            actions = scope.actions_to_run
            if actions is not None and failed:
                await actions.drain_after_failure()
            elif actions is not None:
                await actions.drain(committed=True)
