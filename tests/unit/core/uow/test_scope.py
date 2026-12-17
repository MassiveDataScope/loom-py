"""The invocation scope: frames, the ownership checkpoint, publishing and the invocation error.

Ownership is the security boundary of ADR 0008: a participant is touched
only from the task that owns the scope, never from a ``gather`` child, a
thread or once the scope is closed, while a read of a store that is not
enlisted, or whose unit of work holds no session, works from anywhere.
"""

from __future__ import annotations

import asyncio
import pickle
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, nullcontext
from typing import Any

import pytest
from celery import Celery
from celery.backends.base import BaseBackend
from pymongo import AsyncMongoClient

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import (
    ForeignSessionError,
    NestedElevation,
    NestedIdentityMismatch,
    ScopeOwnershipError,
    StoresNotCommittedError,
    SystemError,
    UndeclaredStoreWrite,
    UnitOfWorkInsideScope,
)
from loom.core.errors.codes import ErrorCode
from loom.core.stores.catalog import StoreKey
from loom.core.stores.uow.abc import UnitOfWork
from loom.core.stores.uow.coordinator import (
    Committed,
    InvocationOutcome,
    NonTransactional,
    OrderedCommits,
    RolledBack,
    StoreOutcome,
    Uncertain,
)
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.testing import make

from ._coordinator_fakes import (
    Boom,
    Effect,
    FalsyBoom,
    Fault,
    Ledger,
    PhasedStore,
)
from .conftest import S0, S1, EnlistScope, LookupInChildTask, ordered_commits

S2 = StoreKey("s2")


def _scope_for(*stores: PhasedStore) -> InvocationScope:
    """Compose a scope owned by the current task, with no stores enlisted yet."""
    return InvocationScope(asyncio.current_task(), ordered_commits(*stores))


class _TargetedOwner:
    def __init__(self, target: object) -> None:
        self._target = target

    @property
    def target(self) -> object:
        return self._target


class _TargetAttribute:
    def __init__(self) -> None:
        self.target = "client(password='secret')"


class _ReprLeaks:
    def __repr__(self) -> str:
        return "client(password='secret')"


class TestFrame:
    def test_stores_are_the_primary_then_the_joined_by_name(self) -> None:
        assert Frame(S1, frozenset({S2, S0})).stores == (S1, S0, S2)

    def test_a_primary_listed_as_joined_is_not_repeated(self) -> None:
        assert Frame(S0, frozenset({S0, S1})).stores == (S0, S1)

    def test_a_frame_joins_nothing_by_default(self) -> None:
        assert Frame(S0).stores == (S0,)


class TestParticipantForFromTheOwner:
    async def test_a_read_of_an_enlisted_store_returns_its_participant(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, stores = await enlisted_scope((S0,))

        participant = scope.participant_for(S0, stores[S0].owner, write=False)

        assert participant is scope.participants[S0]

    async def test_a_read_marks_no_write(self, enlisted_scope: EnlistScope) -> None:
        scope, stores = await enlisted_scope((S0,))

        scope.participant_for(S0, stores[S0].owner, write=False)

        assert scope.participants[S0].wrote is False

    async def test_a_store_that_is_not_enlisted_returns_none_for_a_read(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        assert scope.participant_for(S1, object(), write=False) is None

    @pytest.mark.parametrize("key", [S0, S1], ids=["enlisted", "not-enlisted"])
    async def test_a_write_with_no_execution_running_is_refused(
        self, key: StoreKey, enlisted_scope: EnlistScope
    ) -> None:
        scope, stores = await enlisted_scope((S0,))
        scope.frames.clear()

        with pytest.raises(
            UndeclaredStoreWrite, match="no execution of this invocation is running"
        ):
            scope.participant_for(key, stores[S0].owner, write=True)

        assert scope.participants[S0].wrote is False

    async def test_a_write_marks_the_participant(self, enlisted_scope: EnlistScope) -> None:
        scope, stores = await enlisted_scope((S0,))

        scope.participant_for(S0, stores[S0].owner, write=True)

        assert scope.participants[S0].wrote is True

    async def test_writes_are_numbered_across_the_invocation(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, stores = await enlisted_scope((S0, S1))

        scope.participant_for(S1, stores[S1].owner, write=True)
        scope.participant_for(S0, stores[S0].owner, write=True)

        assert [scope.participants[key].first_write for key in (S1, S0)] == [0, 1]

    async def test_a_later_write_keeps_the_first_write_order(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, stores = await enlisted_scope((S0, S1))
        scope.participant_for(S0, stores[S0].owner, write=True)
        scope.participant_for(S1, stores[S1].owner, write=True)

        scope.participant_for(S0, stores[S0].owner, write=True)

        assert scope.participants[S0].first_write == 0

    async def test_the_first_write_order_drives_the_commit_order(self) -> None:
        ledger = Ledger()
        stores = ledger.phased_stores(S0, S1)
        scope = _scope_for(*stores.values())
        async with scope.frame(Frame(S0, frozenset({S1}))):
            scope.participant_for(S1, stores[S1].owner, write=True)

        await scope.coordinator.finish(scope, None)

        assert [key for key, call in ledger.calls if call == "commit"] == [S1, S0]

    @pytest.mark.parametrize("write", [False, True], ids=["read", "write"])
    async def test_another_owner_of_the_same_store_is_refused(
        self, write: bool, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        with pytest.raises(ForeignSessionError, match=r"store 's0' \(memory://s0\)"):
            scope.participant_for(S0, object(), write=write)

    async def test_the_refusal_names_another_owner_by_its_target(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))
        owner = _TargetedOwner("postgresql://db-b:5432/app")

        with pytest.raises(ForeignSessionError, match=r"store 's0' \(postgresql://db-b:5432/app\)"):
            scope.participant_for(S0, owner, write=False)

    @pytest.mark.parametrize(
        "owner",
        [
            pytest.param(_TargetedOwner(b"secret"), id="target-not-a-str"),
            pytest.param(_TargetAttribute(), id="target-not-a-property"),
        ],
    )
    async def test_the_refusal_ignores_a_target_that_is_not_a_str_property(
        self, owner: object, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        with pytest.raises(ForeignSessionError) as raised:
            scope.participant_for(S0, owner, write=False)

        assert "secret" not in str(raised.value)

    async def test_the_refusal_never_prints_a_mongo_client_s_options(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))
        client: AsyncMongoClient[Any] = AsyncMongoClient(
            "mongodb://loom:hunter2@db.internal/?tlsCertificateKeyFilePassword=keypass",
            connect=False,
        )
        try:
            with pytest.raises(ForeignSessionError) as raised:
                scope.participant_for(S0, client, write=False)
        finally:
            await client.close()

        assert "keypass" not in str(raised.value)

    async def test_the_refusal_names_an_owner_without_a_target_by_its_type_only(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))
        owner = _ReprLeaks()

        with pytest.raises(ForeignSessionError, match="another _ReprLeaks") as raised:
            scope.participant_for(S0, owner, write=False)

        assert "secret" not in str(raised.value)

    async def test_a_refused_write_marks_nothing(self, enlisted_scope: EnlistScope) -> None:
        scope, _ = await enlisted_scope((S0,))

        with pytest.raises(ForeignSessionError):
            scope.participant_for(S0, object(), write=True)

        assert scope.participants[S0].wrote is False


class TestParticipantForASinglePhaseStore:
    """A single-phase participant has no owner: any repository of its store joins it."""

    async def test_a_read_returns_none_as_there_is_no_session_to_join(
        self, autocommit_scope: Callable[[], InvocationScope]
    ) -> None:
        scope = autocommit_scope()

        assert scope.participant_for(S1, object(), write=False) is None

    async def test_a_read_from_a_gather_child_returns_none(
        self,
        autocommit_scope: Callable[[], InvocationScope],
        lookup_in_child_task: LookupInChildTask,
    ) -> None:
        scope = autocommit_scope()

        assert await lookup_in_child_task(scope, S1, False) == [None]

    async def test_a_write_from_a_gather_child_is_refused(
        self,
        autocommit_scope: Callable[[], InvocationScope],
        lookup_in_child_task: LookupInChildTask,
    ) -> None:
        scope = autocommit_scope()

        with pytest.raises(ScopeOwnershipError):
            await lookup_in_child_task(scope, S1, True)

    async def test_a_write_returns_its_participant(
        self, autocommit_scope: Callable[[], InvocationScope]
    ) -> None:
        scope = autocommit_scope()

        assert scope.participant_for(S1, object(), write=True) is scope.participants[S1]

    async def test_a_write_is_recorded(
        self, autocommit_scope: Callable[[], InvocationScope]
    ) -> None:
        scope = autocommit_scope()

        scope.participant_for(S1, object(), write=True)

        assert scope.participants[S1].wrote is True

    async def test_its_write_is_reported_as_non_transactional(
        self, autocommit_scope: Callable[[], InvocationScope]
    ) -> None:
        scope = autocommit_scope()
        scope.participant_for(S1, object(), write=True)

        outcome = await scope.coordinator.finish(scope, Boom("business"))

        assert make(NonTransactional, key=S1, wrote=True) in outcome.stores

    async def test_a_failure_after_its_write_raises_stores_not_committed(
        self, autocommit_scope: Callable[[], InvocationScope]
    ) -> None:
        scope = autocommit_scope()
        scope.participant_for(S1, object(), write=True)
        error = Boom("business")

        outcome = await scope.coordinator.finish(scope, error)

        assert isinstance(outcome.exception_to_raise(error), StoresNotCommittedError)


class TestOwnership:
    @pytest.mark.parametrize("write", [False, True], ids=["read", "write"])
    async def test_a_gather_child_touching_a_participant_is_refused(
        self, write: bool, enlisted_scope: EnlistScope, lookup_in_child_task: LookupInChildTask
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        with pytest.raises(ScopeOwnershipError, match="task other than the one that owns it"):
            await lookup_in_child_task(scope, S0, write)

    async def test_a_gather_child_reading_a_store_that_is_not_enlisted_reads_per_call(
        self, enlisted_scope: EnlistScope, lookup_in_child_task: LookupInChildTask
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        assert await lookup_in_child_task(scope, S1, False) == [None]

    async def test_a_gather_child_writing_a_store_that_is_not_enlisted_is_refused(
        self, enlisted_scope: EnlistScope, lookup_in_child_task: LookupInChildTask
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        with pytest.raises(ScopeOwnershipError):
            await lookup_in_child_task(scope, S1, True)

    async def test_a_thread_touching_a_participant_is_refused(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, stores = await enlisted_scope((S0,))

        with pytest.raises(ScopeOwnershipError, match="thread without its event loop"):
            await asyncio.to_thread(scope.participant_for, S0, stores[S0].owner, write=False)

    async def test_a_thread_reading_a_store_that_is_not_enlisted_reads_per_call(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))

        assert await asyncio.to_thread(scope.participant_for, S1, object(), write=False) is None

    async def test_a_closed_scope_is_refused(self, enlisted_scope: EnlistScope) -> None:
        scope, stores = await enlisted_scope((S0,))
        await scope.coordinator.finish(scope, None)

        with pytest.raises(ScopeOwnershipError, match="already closed"):
            scope.participant_for(S0, stores[S0].owner, write=False)

    async def test_a_scope_without_an_owner_task_is_refused(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, stores = await enlisted_scope((S0,))
        scope.owner_task = None

        with pytest.raises(ScopeOwnershipError, match="task other than the one that owns it"):
            scope.participant_for(S0, stores[S0].owner, write=False)

    async def test_a_scope_without_an_owner_task_is_refused_from_a_loop_callback(
        self, enlisted_scope: EnlistScope
    ) -> None:
        """No task is running in a callback either: ``None is None`` must not pass."""
        scope, stores = await enlisted_scope((S0,))
        scope.owner_task = None
        looked_up: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

        def lookup() -> None:
            try:
                looked_up.set_result(scope.participant_for(S0, stores[S0].owner, write=False))
            except ScopeOwnershipError as error:
                looked_up.set_exception(error)

        asyncio.get_running_loop().call_soon(lookup)

        with pytest.raises(ScopeOwnershipError):
            await looked_up

    async def test_the_ownership_error_is_a_system_error_with_its_code(
        self, enlisted_scope: EnlistScope
    ) -> None:
        scope, _ = await enlisted_scope((S0,))
        scope.owner_task = None

        with pytest.raises(ScopeOwnershipError) as raised:
            scope.participant_for(S0, object(), write=False)

        assert raised.value.code == ErrorCode.INVOCATION_SCOPE_FOREIGN_TASK


class TestWritesStayInTheInnermostFrame:
    async def test_a_write_to_a_store_outside_it_is_refused(self) -> None:
        stores = make(Ledger).phased_stores(S0, S1)

        async with (
            InvocationScope.open(ordered_commits(*stores.values())) as scope,
            scope.frame(make(Frame, primary=S0)),
        ):
            with pytest.raises(
                UndeclaredStoreWrite,
                match=r"a write to store 's1' .* is refused: .* declares only store 's0'; ",
            ) as raised:
                scope.participant_for(S1, stores[S1].owner, write=True)

        assert (raised.value.code, raised.value.is_retryable) == (
            ErrorCode.UNDECLARED_STORE_WRITE,
            False,
        )

    async def test_an_enlisted_store_of_an_outer_frame_refuses_the_write_and_records_nothing(
        self,
    ) -> None:
        stores = make(Ledger).phased_stores(S0, S1)

        async with InvocationScope.open(ordered_commits(*stores.values())) as scope:
            async with scope.frame(make(Frame, primary=S1)), scope.frame(make(Frame, primary=S0)):
                with pytest.raises(UndeclaredStoreWrite):
                    scope.participant_for(S1, stores[S1].owner, write=True)
            wrote = scope.participants[S1].wrote

        assert wrote is False

    async def test_a_read_of_an_enlisted_store_of_an_outer_frame_joins_it(self) -> None:
        stores = make(Ledger).phased_stores(S0, S1)

        async with InvocationScope.open(ordered_commits(*stores.values())) as scope:
            async with scope.frame(make(Frame, primary=S1)), scope.frame(make(Frame, primary=S0)):
                found = scope.participant_for(S1, stores[S1].owner, write=False)
            enlisted = scope.participants[S1]

        assert found is enlisted

    async def test_a_write_to_a_store_of_it_is_recorded(self) -> None:
        stores = make(Ledger).phased_stores(S0)

        async with (
            InvocationScope.open(ordered_commits(*stores.values())) as scope,
            scope.frame(make(Frame, primary=S0)),
        ):
            participant = scope.participant_for(S0, stores[S0].owner, write=True)

        assert participant is not None
        assert participant.wrote is True


class TestIsOwnedHere:
    async def test_the_owner_task_owns_the_scope(self) -> None:
        assert _scope_for().is_owned_here() is True

    async def test_a_gather_child_does_not(self) -> None:
        scope = _scope_for()

        async def owned() -> bool:
            return scope.is_owned_here()

        assert await asyncio.gather(owned()) == [False]

    async def test_a_closed_scope_is_owned_by_no_one(self) -> None:
        scope = _scope_for()
        scope.closed = True

        assert scope.is_owned_here() is False


class TestFindHandle:
    def test_without_a_scope_there_is_none(self) -> None:
        assert InvocationScope.find_handle(S0, object(), write=False) is None

    async def test_it_is_the_session_of_the_published_scope_s_participant(self) -> None:
        stores = make(Ledger).phased_stores(S0)

        async with InvocationScope.open(ordered_commits(*stores.values())) as scope:
            enlisted = await scope.coordinator.enlist(scope, S0)
            found = InvocationScope.find_handle(S0, stores[S0].owner, write=False)
            held = enlisted.handle

        assert found is held

    async def test_a_participant_s_session_is_not_none(self) -> None:
        stores = make(Ledger).phased_stores(S0)

        async with InvocationScope.open(ordered_commits(*stores.values())) as scope:
            await scope.coordinator.enlist(scope, S0)
            found = InvocationScope.find_handle(S0, stores[S0].owner, write=False)

        assert found is not None


class TestFindParticipant:
    def test_without_a_scope_there_is_none(self) -> None:
        assert InvocationScope.find_participant(S0, object(), write=True) is None

    async def test_it_is_the_participant_of_the_published_scope(self) -> None:
        stores = make(Ledger).phased_stores(S0)

        async with (
            InvocationScope.open(ordered_commits(*stores.values())) as scope,
            scope.frame(make(Frame, primary=S0)),
        ):
            enlisted = scope.participants[S0]
            found = InvocationScope.find_participant(S0, stores[S0].owner, write=True)

        assert found is enlisted
        assert enlisted.wrote is True

    async def test_it_goes_through_the_ownership_checkpoint(self) -> None:
        stores = make(Ledger).phased_stores(S0)

        async def lookup() -> object:
            return InvocationScope.find_participant(S0, stores[S0].owner, write=False)

        async with InvocationScope.open(ordered_commits(*stores.values())) as scope:
            await scope.coordinator.enlist(scope, S0)
            child = asyncio.gather(lookup())
            with pytest.raises(ScopeOwnershipError):
                await child


class TestSuspended:
    async def test_no_scope_is_published_inside(self) -> None:
        async with InvocationScope.open(ordered_commits()):
            with InvocationScope.suspended():
                inside = InvocationScope.find_current()

        assert inside is None

    async def test_the_scope_is_published_again_afterwards(self) -> None:
        async with InvocationScope.open(ordered_commits()) as scope:
            with InvocationScope.suspended():
                pass
            after = InvocationScope.find_current()

        assert after is scope


class TestTransaction:
    def _transaction(self, store: PhasedStore) -> AbstractAsyncContextManager[InvocationScope]:
        assert isinstance(store, UnitOfWork)
        return InvocationScope.transaction(OrderedCommits.from_unit_of_work(S0, store), Frame(S0))

    async def test_a_clean_block_commits_the_unit_of_work(self) -> None:
        ledger = Ledger()
        store = PhasedStore(S0, ledger)

        async with self._transaction(store):
            store.write("row")

        assert ledger.persisted[S0] == ["row"]

    async def test_the_unit_of_work_is_the_participant_of_its_store(self) -> None:
        store = PhasedStore(S0, Ledger())

        async with self._transaction(store) as scope:
            handle = scope.participants[S0].handle

        assert handle is not None

    @pytest.mark.parametrize("error", [Boom, FalsyBoom], ids=["boom", "falsy"])
    async def test_a_failing_block_rolls_back_and_propagates(self, error: type[Boom]) -> None:
        ledger = Ledger()
        store = PhasedStore(S0, ledger)

        async def fail() -> None:
            async with self._transaction(store):
                store.write("row")
                raise error("body")

        with pytest.raises(error, match="body"):
            await fail()

        assert ledger.calls_of(S0) == ["begin", "rollback", "close"]

    async def test_a_failed_commit_raises_its_cause(self) -> None:
        store = PhasedStore(S0, Ledger(), Fault("commit", Effect.RAISE))

        async def commit() -> None:
            async with self._transaction(store):
                pass

        with pytest.raises(Boom, match="commit failed"):
            await commit()

    async def test_a_commit_failure_is_raised_as_itself(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = PhasedStore(S0, Ledger())

        async def exhausted() -> None:
            raise StopAsyncIteration("commit")

        monkeypatch.setattr(store, "commit", exhausted)

        async def commit() -> None:
            async with self._transaction(store):
                pass

        with pytest.raises(StopAsyncIteration, match="commit"):
            await commit()

    async def test_a_failed_entry_drains_even_when_closing_is_cancelled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ledger = Ledger()
        first = PhasedStore(S0, ledger)
        drained: list[bool] = []

        async def cancelled() -> None:
            raise asyncio.CancelledError

        async def drain_after_failure(channel: PostCommitChannel) -> None:
            drained.append(True)

        monkeypatch.setattr(first, "close", cancelled)
        monkeypatch.setattr(PostCommitChannel, "drain_after_failure", drain_after_failure)
        transaction = InvocationScope.transaction(
            ordered_commits(first, PhasedStore(S1, ledger, Fault("begin", Effect.RAISE))),
            make(Frame, primary=S0, joined=frozenset({S1})),
        )

        with pytest.raises(asyncio.CancelledError):
            async with transaction:
                pass

        assert drained == [True]

    async def test_the_block_queues_on_a_channel_of_its_own(self) -> None:
        async with self._transaction(PhasedStore(S0, Ledger())) as scope:
            bound = PostCommitChannel.active_channel()

        assert (bound is not None, bound is scope.post_commit) == (True, True)
        assert PostCommitChannel.active_channel() is None

    async def test_the_scope_is_unpublished_afterwards(self) -> None:
        async with self._transaction(PhasedStore(S0, Ledger())):
            pass

        assert InvocationScope.find_current() is None


class TestFramePush:
    async def test_the_frame_is_on_top_while_the_execution_runs(self) -> None:
        scope = _scope_for(*make(Ledger).phased_stores(S0).values())
        frame = make(Frame, primary=S0)

        async with scope.frame(frame):
            assert scope.frames == [frame]

    async def test_frames_stack_innermost_last(self) -> None:
        scope = _scope_for(*make(Ledger).phased_stores(S0, S1).values())
        outer, inner = make(Frame, primary=S0), make(Frame, primary=S1)

        async with scope.frame(outer), scope.frame(inner):
            assert scope.frames == [outer, inner]

    async def test_it_enlists_the_stores_of_the_frame_in_order(self) -> None:
        scope = _scope_for(*make(Ledger).phased_stores(S0, S1, S2).values())

        async with scope.frame(Frame(S1, frozenset({S0}))):
            pass

        assert list(scope.participants) == [S1, S0]

    async def test_a_store_already_enlisted_is_not_begun_again(self) -> None:
        ledger = Ledger()
        scope = _scope_for(PhasedStore(S0, ledger))

        async with scope.frame(make(Frame, primary=S0)), scope.frame(make(Frame, primary=S0)):
            pass

        assert ledger.calls_of(S0) == ["begin"]

    @pytest.mark.parametrize(
        ("fault", "fails", "enlisted"),
        [
            (None, False, [S0]),
            (None, True, [S0]),
            (Fault("begin", Effect.RAISE), False, []),
        ],
        ids=["clean", "execution-fails", "enlisting-fails"],
    )
    async def test_the_frame_is_popped_afterwards(
        self, fault: Fault | None, fails: bool, enlisted: list[StoreKey]
    ) -> None:
        """A store whose enlistment failed is not registered either."""
        scope = _scope_for(PhasedStore(S0, Ledger(), fault))
        raised = pytest.raises(Boom) if fault is not None or fails else nullcontext()

        with raised:
            async with scope.frame(make(Frame, primary=S0)):
                if fails:
                    raise Boom

        assert (scope.frames, list(scope.participants)) == ([], enlisted)

    async def test_a_cancelled_enlistment_pops_the_frame_and_registers_nothing(self) -> None:
        ledger = Ledger()
        store = PhasedStore(S0, ledger, Fault("begin", Effect.CANCEL))
        scope = InvocationScope(None, ordered_commits(store))

        async def run() -> None:
            scope.owner_task = asyncio.current_task()
            async with scope.frame(make(Frame, primary=S0)):
                pass

        task = asyncio.create_task(run())
        await ledger.blocked.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert (scope.frames, scope.participants) == ([], {})

    async def test_a_frame_pushed_from_another_task_is_refused_before_anything_changes(
        self,
    ) -> None:
        scope = _scope_for(PhasedStore(S0, Ledger()))

        async def push() -> None:
            async with scope.frame(make(Frame, primary=S0)):
                pass

        pushing = asyncio.create_task(push())  # runs only once awaited below

        with pytest.raises(ScopeOwnershipError):
            await pushing

        assert (scope.frames, scope.participants) == ([], {})


class TestInvocation:
    async def test_no_scope_is_published_outside_an_invocation(self) -> None:
        assert InvocationScope.find_current() is None

    async def test_the_scope_is_published_inside(self) -> None:
        async with InvocationScope.open(ordered_commits()) as scope:
            assert InvocationScope.find_current() is scope

    async def test_the_current_task_owns_it(self) -> None:
        async with InvocationScope.open(ordered_commits()) as scope:
            assert scope.owner_task is asyncio.current_task()

    async def test_the_scope_is_unpublished_after_a_clean_exit(self) -> None:
        async with InvocationScope.open(ordered_commits()):
            pass

        assert InvocationScope.find_current() is None

    async def test_the_scope_is_unpublished_after_a_failure(self) -> None:
        coordinator = ordered_commits()

        with pytest.raises(Boom):
            async with InvocationScope.open(coordinator):
                raise Boom

        assert InvocationScope.find_current() is None

    async def test_a_clean_exit_commits_what_the_caller_did_not_finish(self) -> None:
        async with InvocationScope.open(ordered_commits(PhasedStore(S0, Ledger()))) as scope:
            await scope.coordinator.enlist(scope, S0)

        assert scope.outcome == make(InvocationOutcome, stores=(make(Committed, key=S0),))

    async def test_a_failure_rolls_back_what_the_caller_did_not_finish(self) -> None:
        error = Boom()
        scopes: list[InvocationScope] = []
        coordinator = ordered_commits(PhasedStore(S0, Ledger()))

        async def enlist_then_fail() -> None:
            async with InvocationScope.open(coordinator) as scope:
                scopes.append(scope)
                await scope.coordinator.enlist(scope, S0)
                raise error

        with pytest.raises(Boom):
            await enlist_then_fail()

        assert scopes[0].outcome == make(
            InvocationOutcome, stores=(make(RolledBack, key=S0, cause=error),)
        )

    async def test_the_failure_itself_propagates(self) -> None:
        error = Boom()

        coordinator = ordered_commits()

        with pytest.raises(Boom) as raised:
            async with InvocationScope.open(coordinator):
                raise error

        assert raised.value is error

    async def test_a_scope_the_caller_finished_is_not_finished_again(self) -> None:
        ledger = Ledger()
        async with InvocationScope.open(ordered_commits(PhasedStore(S0, ledger))) as scope:
            await scope.coordinator.enlist(scope, S0)
            await scope.coordinator.finish(scope, None)

        assert ledger.calls_of(S0) == ["begin", "flush", "commit", "close"]

    async def test_the_scope_is_closed_on_exit(self) -> None:
        async with InvocationScope.open(ordered_commits()) as scope:
            pass

        assert scope.closed is True

    async def test_a_cancelled_body_rolls_back_and_the_cancellation_propagates(self) -> None:
        ledger = Ledger()
        scopes: list[InvocationScope] = []

        async def run() -> None:
            async with InvocationScope.open(ordered_commits(PhasedStore(S0, ledger))) as scope:
                scopes.append(scope)
                await scope.coordinator.enlist(scope, S0)
                await asyncio.Event().wait()

        task = asyncio.create_task(run())
        while not scopes or S0 not in scopes[0].participants:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert ledger.calls_of(S0) == ["begin", "rollback", "close"]

    async def test_a_scope_opened_in_a_child_task_is_not_seen_by_the_parent(self) -> None:
        async def open_one() -> None:
            async with InvocationScope.open(ordered_commits()):
                await asyncio.sleep(0)

        await asyncio.create_task(open_one())

        assert InvocationScope.find_current() is None


class TestRefuseInsideOpenScope:
    def _passes_the_guard(self) -> bool:
        InvocationScope.refuse_inside_open_scope(object())
        return True

    def test_outside_a_scope_nothing_is_refused(self) -> None:
        assert self._passes_the_guard() is True

    async def test_inside_an_open_scope_the_unit_of_work_is_refused(self) -> None:
        async with InvocationScope.open(ordered_commits(PhasedStore(S0, Ledger()))):
            with pytest.raises(UnitOfWorkInsideScope, match="`async with object`"):
                InvocationScope.refuse_inside_open_scope(object())

    async def test_a_closed_scope_a_task_still_sees_refuses_nothing(self) -> None:
        go = asyncio.Event()
        survivors: list[asyncio.Task[bool]] = []

        async def late() -> bool:
            await go.wait()
            return self._passes_the_guard()

        async with InvocationScope.open(ordered_commits(PhasedStore(S0, Ledger()))):
            survivors.append(asyncio.create_task(late()))
        go.set()

        assert await survivors[0] is True


class TestInvocationOutcome:
    def test_a_clean_invocation_raises_nothing(self) -> None:
        outcome = make(InvocationOutcome, stores=(make(Committed, key=S0), make(Committed, key=S1)))

        assert outcome.exception_to_raise(None) is None

    def test_a_non_transactional_write_beside_a_commit_raises_nothing(self) -> None:
        outcome = make(
            InvocationOutcome,
            stores=(make(Committed, key=S0), make(NonTransactional, key=S1, wrote=True)),
        )

        assert outcome.exception_to_raise(None) is None

    def test_one_store_re_raises_its_commit_failure(self) -> None:
        cause = Boom("commit")

        outcome = make(InvocationOutcome, stores=(make(RolledBack, key=S0, cause=cause),))

        assert outcome.exception_to_raise(None) is cause

    def test_one_uncertain_store_raises_a_non_retryable_error_caused_by_the_driver(self) -> None:
        """T101: a retry of a commit whose result is unknown may apply it twice."""
        cause = ConnectionError("ack lost")

        error = make(
            InvocationOutcome, stores=(make(Uncertain, key=S0, cause=cause),)
        ).exception_to_raise(None)

        assert isinstance(error, StoresNotCommittedError)
        assert (error.is_retryable, error.__cause__) == (False, cause)

    def test_one_store_re_raises_the_business_error(self) -> None:
        error = Boom("business")

        outcome = make(InvocationOutcome, stores=(make(RolledBack, key=S0, cause=error),))

        assert outcome.exception_to_raise(error) is error

    def test_a_business_error_beside_a_non_transactional_store_is_re_raised(self) -> None:
        error = Boom("business")
        outcome = make(InvocationOutcome, stores=(make(NonTransactional, key=S0, wrote=True),))

        assert outcome.exception_to_raise(error) is error

    def test_two_stores_that_both_rolled_back_re_raise_the_first_failure(self) -> None:
        first, second = Boom("first"), Boom("second")

        outcome = make(
            InvocationOutcome,
            stores=(make(RolledBack, key=S0, cause=first), make(RolledBack, key=S1, cause=second)),
        )

        assert outcome.exception_to_raise(None) is first

    def test_a_non_transactional_store_that_never_wrote_does_not_split(self) -> None:
        cause = Boom("commit")
        outcome = make(
            InvocationOutcome,
            stores=(
                make(RolledBack, key=S0, cause=cause),
                make(NonTransactional, key=S1, wrote=False),
            ),
        )

        assert outcome.exception_to_raise(None) is cause

    @pytest.mark.parametrize(
        "stores",
        [
            (make(Committed, key=S0), make(RolledBack, key=S1, cause=Boom("commit"))),
            (
                make(NonTransactional, key=S0, wrote=True),
                make(RolledBack, key=S1, cause=Boom("commit")),
            ),
            (
                make(RolledBack, key=S0, cause=Boom("commit")),
                make(Uncertain, key=S1, cause=ConnectionError("ack")),
            ),
            (
                make(Uncertain, key=S0, cause=ConnectionError("ack")),
                make(NonTransactional, key=S1, wrote=False),
            ),
        ],
        ids=["committed-and-rolled-back", "wrote-and-rolled-back", "uncertain", "uncertain-only"],
    )
    def test_stores_that_ended_apart_raise_stores_not_committed(
        self, stores: tuple[StoreOutcome, ...]
    ) -> None:
        assert isinstance(
            make(InvocationOutcome, stores=stores).exception_to_raise(None), StoresNotCommittedError
        )

    def test_stores_not_committed_carries_the_outcome(self) -> None:
        outcome = make(
            InvocationOutcome,
            stores=(make(Committed, key=S0), make(RolledBack, key=S1, cause=Boom("commit"))),
        )

        error = outcome.exception_to_raise(None)

        assert isinstance(error, StoresNotCommittedError)
        assert error.outcome is outcome

    def test_stores_not_committed_is_caused_by_the_first_failure(self) -> None:
        cause = Boom("commit")

        error = make(
            InvocationOutcome,
            stores=(make(Committed, key=S0), make(RolledBack, key=S1, cause=cause)),
        ).exception_to_raise(None)

        assert error is not None
        assert error.__cause__ is cause

    def test_a_business_error_after_a_non_transactional_write_raises_stores_not_committed(
        self,
    ) -> None:
        error = Boom("business")
        outcome = make(
            InvocationOutcome,
            stores=(
                make(NonTransactional, key=S0, wrote=True),
                make(RolledBack, key=S1, cause=Boom("rollback")),
            ),
        )

        translated = outcome.exception_to_raise(error)

        assert translated is not None
        assert translated.__cause__ is error

    def test_an_interruption_is_never_translated(self) -> None:
        cancelled = asyncio.CancelledError()
        outcome = make(
            InvocationOutcome,
            stores=(
                make(NonTransactional, key=S0, wrote=True),
                make(RolledBack, key=S1, cause=cancelled),
            ),
        )

        assert outcome.exception_to_raise(cancelled) is cancelled


_SPLIT_STORE_ERROR = StoresNotCommittedError.from_outcome(
    make(
        InvocationOutcome,
        stores=(make(Committed, key=S0), make(RolledBack, key=S1, cause=Boom("pw=1"))),
    )
)
_ONE_STORE_ERROR = StoresNotCommittedError.from_outcome(
    make(InvocationOutcome, stores=(make(Committed, key=S0),))
)

_ERRORS = [
    pytest.param(ScopeOwnershipError("closed"), id="ownership"),
    pytest.param(UnitOfWorkInsideScope.entering(object()), id="inside-scope"),
    pytest.param(_SPLIT_STORE_ERROR, id="stores"),
    pytest.param(NestedIdentityMismatch.joining("Child"), id="nested-identity"),
    pytest.param(NestedElevation.opening("Child", frozenset({"editor"})), id="nested-elevation"),
]


class TestErrors:
    @pytest.mark.parametrize("error", _ERRORS)
    def test_each_error_is_not_retryable(self, error: SystemError) -> None:
        assert error.is_retryable is False

    def test_stores_not_committed_names_every_store_and_how_it_ended(self) -> None:
        error = _SPLIT_STORE_ERROR

        assert str(error) == (
            "the stores of this invocation did not all commit: s0=Committed, s1=RolledBack"
        )

    def test_stores_not_committed_has_its_code(self) -> None:
        error = _ONE_STORE_ERROR

        assert error.code == ErrorCode.STORES_NOT_COMMITTED

    def test_stores_not_committed_pickles_its_message(self) -> None:
        error = _SPLIT_STORE_ERROR

        restored = pickle.loads(pickle.dumps(error))

        assert (type(restored), str(restored)) == (StoresNotCommittedError, str(error))

    def test_stores_not_committed_pickles_its_code(self) -> None:
        error = _ONE_STORE_ERROR

        assert pickle.loads(pickle.dumps(error)).code == ErrorCode.STORES_NOT_COMMITTED

    def test_stores_not_committed_leaves_the_outcome_behind(self) -> None:
        error = _SPLIT_STORE_ERROR

        assert pickle.loads(pickle.dumps(error)).outcome is None

    def test_stores_not_committed_pickles_no_cause_text(self) -> None:
        error = _SPLIT_STORE_ERROR

        assert b"pw=1" not in pickle.dumps(error)

    def test_stores_not_committed_pickles_with_an_unpicklable_cause(self) -> None:
        cause = Boom()
        cause.socket = _Unpicklable()  # type: ignore[attr-defined]
        error = StoresNotCommittedError.from_outcome(
            make(
                InvocationOutcome,
                stores=(make(Committed, key=S0), make(RolledBack, key=S1, cause=cause)),
            )
        )

        assert pickle.loads(pickle.dumps(error)).message == error.message

    @pytest.mark.parametrize("error", _ERRORS)
    def test_each_error_pickles_to_its_type_and_message(self, error: Exception) -> None:
        restored = pickle.loads(pickle.dumps(error))

        assert (type(restored), str(restored)) == (type(error), str(error))

    @pytest.mark.parametrize(
        "error",
        [
            *_ERRORS,
            pytest.param(
                ForeignSessionError.between("store 's0' (b.db)", "store 's0' (a.db)"),
                id="foreign-session",
            ),
        ],
    )
    def test_each_error_crosses_the_celery_json_result_backend(self, error: Exception) -> None:
        app = Celery("loom-scope-tests", set_as_current=False)
        backend = BaseBackend(app=app, serializer="json")

        restored = backend.exception_to_python(backend.prepare_exception(error))

        assert (type(restored), str(restored)) == (type(error), str(error))

    @pytest.mark.parametrize(
        ("error", "code", "message"),
        [
            pytest.param(
                NestedIdentityMismatch.joining("Child"),
                ErrorCode.NESTED_IDENTITY_MISMATCH,
                "Child would join the open unit of work as another identity; "
                "invoke it with the same identity, or dispatch a job that runs as the other one",
                id="nested-identity",
            ),
            pytest.param(
                NestedElevation.opening("Child", frozenset({"b", "a"})),
                ErrorCode.NESTED_ELEVATION,
                "Child cannot run inside an execution that elevated a, b; "
                "elevate inside Child instead, or dispatch a job",
                id="nested-elevation",
            ),
        ],
    )
    def test_each_nesting_error_has_its_code_and_message(
        self, error: SystemError, code: ErrorCode, message: str
    ) -> None:
        assert (error.code, str(error)) == (code, message)

    def test_uow_inside_scope_names_the_unit_of_work(self) -> None:
        error = UnitOfWorkInsideScope.entering(PhasedStore(S0, Ledger()))

        assert "`async with PhasedStore` inside an invocation scope" in str(error)

    def test_uow_inside_scope_has_its_code(self) -> None:
        assert UnitOfWorkInsideScope.entering(object()).code == ErrorCode.UOW_INSIDE_SCOPE


class _Unpicklable:
    def __reduce__(self) -> Any:
        raise TypeError("cannot pickle a socket")
