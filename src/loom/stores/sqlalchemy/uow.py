"""SQLAlchemy implementation of the UnitOfWork protocol.

Wraps a :class:`~loom.stores.sqlalchemy.session_manager.SessionManager`
to provide a single, atomic transaction scope per UseCase execution.

:meth:`SQLAlchemyUnitOfWork.begin` opens an ``AsyncSession`` from the
``SessionManager``. The unit of work is a participant of an invocation scope
(:mod:`loom.core.stores.uow.scope`): repositories, ``@transactional`` and
:attr:`~loom.stores.sqlalchemy.session_manager.SessionManager.active_session`
find its :attr:`~SQLAlchemyUnitOfWork.session` through the scope, never
through a context variable of their own.

On :meth:`commit` the session is committed.  On :meth:`rollback` all pending
changes are discarded.  The explicit methods leave the session open: closing
it is the job of
:meth:`SQLAlchemyUnitOfWork.close`, which the ordered-commits coordinator
calls phase by phase. A unit of work entered by hand (``async with uow:``)
runs as the only participant of an invocation of its own.

Usage::

    factory = SQLAlchemyUnitOfWorkFactory(session_manager)
    executor = UseCaseExecutor(compiler, uow_factory=factory)
"""

from __future__ import annotations

import logging
from contextlib import AbstractAsyncContextManager
from typing import Any, ClassVar, Self, cast

from sqlalchemy import event
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction
from sqlalchemy.util import await_only

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import InvalidUse
from loom.core.stores.uow.abc import UnitOfWork, UowEvent
from loom.core.stores.uow.alone import EntersAlone, single_store
from loom.core.stores.uow.coordinator import CommitUncertain, PhysicalStore
from loom.core.stores.uow.scope import InvocationScope, current_scope, unscoped
from loom.stores.sqlalchemy.integrity import translate_integrity_errors
from loom.stores.sqlalchemy.session_manager import SessionManager, bare_url

_log = logging.getLogger(__name__)


class SQLAlchemyUnitOfWork(EntersAlone):
    """Async SQLAlchemy Unit of Work backed by ``SessionManager``.

    Manages a single ``AsyncSession`` lifetime: opens it in :meth:`begin`,
    commits or rolls back, and exposes it as :attr:`session`, which the
    repositories of its store join through the invocation scope without
    needing an explicit session argument.

    Args:
        session_manager: Session factory used to create the underlying
            ``AsyncSession``.

    Leaving the block commits the transaction.

    Example::

        uow = SQLAlchemyUnitOfWork(session_manager)
        async with uow:
            await repo.create(entity)
    """

    is_transactional: ClassVar[bool] = True
    is_phased: ClassVar[bool] = True

    def __init__(
        self,
        session_manager: SessionManager,
        *,
        read_only: bool = False,
        session: AsyncSession | None = None,
    ) -> None:
        self._session_manager = session_manager
        self._store = session_manager.store
        self._session: AsyncSession | None = None
        self._session_cm: Any = None
        self._read_only = read_only
        self._caller_session = session
        self._enlisted_session: AsyncSession | None = None

    def invocation(
        self, *, post_commit: PostCommitChannel | None = None
    ) -> AbstractAsyncContextManager[InvocationScope]:
        """Run this unit of work as the store's participant."""
        if self._caller_session is not None and not self._read_only:
            _CallerOwnedCommit.require_transaction_owner(self._caller_session)
        return single_store(
            self._store,
            self,
            post_commit=post_commit,
            read_only=self._read_only,
            defer=self._defer_to_caller if self._caller_session is not None else None,
        )

    def _defer_to_caller(self, channel: PostCommitChannel) -> None:
        if self._caller_session is not None and channel.has_actions:
            _CallerOwnedCommit.for_session(self._caller_session).adopt(channel)

    async def __aenter__(self) -> Self:
        """Join a session already enlisted by the same manager, or open an invocation."""
        scope = current_scope()
        if scope is not None and not scope.closed:
            scope.require_owner()
            participant = scope.participants.get(self._store)
            if (
                participant is not None
                and participant.accepts(self.owner)
                and participant.handle is not None
            ):
                if self.session is not None:
                    raise InvalidUse("SQLAlchemyUnitOfWork is already entered")
                self._enlisted_session = cast(AsyncSession, participant.handle)
                return self
        return await super().__aenter__()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Release a joined handle, or settle the invocation this unit owns."""
        if self._enlisted_session is not None:
            self._enlisted_session = None
        else:
            await super().__aexit__(exc_type, exc_val, exc_tb)

    async def begin(self) -> None:
        """Open a new ``AsyncSession``.

        Raises:
            InvalidUse: If :meth:`begin` has already been called without
                a matching :meth:`commit` or :meth:`rollback`.
        """
        if self._session is not None:
            raise InvalidUse("SQLAlchemyUnitOfWork.begin() called twice without commit/rollback")

        if self._caller_session is not None:
            self._session = self._caller_session
            return
        self._session_cm = self._session_manager.session(close=self._close_session)
        self._session = await self._session_cm.__aenter__()
        _log.debug(UowEvent.TRANSACTION_BEGAN)

    @property
    def owner(self) -> SessionManager:
        """The session manager every session of this unit of work comes from."""
        return self._session_manager

    @property
    def session(self) -> AsyncSession | None:
        """The open session, between :meth:`begin` and :meth:`close`."""
        return self._session if self._enlisted_session is None else self._enlisted_session

    @property
    def physical(self) -> PhysicalStore:
        """The database this unit of work writes to, named by its URL without credentials."""
        return PhysicalStore(
            backend="sqlalchemy", target=bare_url(self._session_manager.engine.url)
        )

    @translate_integrity_errors()
    async def flush(self) -> None:
        """Send pending changes to the database without committing them.

        Raises:
            InvalidUse: If :meth:`begin` has not been called.
            Conflict: If the database refused a constraint, as the repository's writes raise it.
            SystemError: If it reported any other integrity violation.
        """
        session = self.session
        if session is None:
            raise InvalidUse("SQLAlchemyUnitOfWork.flush() called before begin()")
        if self._read_only or self._caller_session is not None:
            return
        if self._enlisted_session is not None:
            self.owner.joined_session(write=True)
        await session.flush()

    @translate_integrity_errors()
    async def commit(self) -> None:
        """Flush and commit all pending changes to the database.

        The session stays open; closing it is the job of :meth:`close`.

        Raises:
            InvalidUse: If :meth:`begin` has not been called.
            Conflict: If the database refused a constraint, deferred ones
                included, as the repository's writes raise it.
            SystemError: If it reported any other integrity violation.
            CommitUncertain: If the connection failed during ``COMMIT``
                (``OperationalError``, ``InterfaceError``, an invalidated
                connection, or an ``OSError`` such as a timeout): the commit
                may have been applied. The connection is invalidated first,
                so it never returns to the pool.
        """
        if self._session is None:
            raise InvalidUse("SQLAlchemyUnitOfWork.commit() called before begin()")
        if self._read_only or self._caller_session is not None:
            return
        try:
            await self._session.commit()
        except (DBAPIError, OSError) as exc:
            if isinstance(exc, OSError | OperationalError | InterfaceError) or (
                exc.connection_invalidated
            ):
                await self._invalidate(self._session)
                raise CommitUncertain(exc) from exc
            raise
        _log.debug(UowEvent.TRANSACTION_COMMITTED)

    @staticmethod
    async def _invalidate(session: AsyncSession) -> None:
        try:
            await session.invalidate()
        except Exception:
            _log.exception(UowEvent.INVALIDATE_FAILED)

    async def rollback(self) -> None:
        """Discard all pending changes.

        The session stays open; closing it is the job of :meth:`close`.

        Raises:
            InvalidUse: If :meth:`begin` has not been called.
        """
        if self._session is None:
            raise InvalidUse("SQLAlchemyUnitOfWork.rollback() called before begin()")
        if self._caller_session is not None:
            return
        await self._session.rollback()
        _log.debug(UowEvent.TRANSACTION_ROLLED_BACK)

    async def close(self) -> None:
        """Wait for the session to close even when the owner is cancelled."""
        session_cm, self._session_cm, self._session = self._session_cm, None, None
        if session_cm is not None:
            await session_cm.__aexit__(None, None, None)

    async def _close_session(self, session: AsyncSession) -> None:
        """Close the session after invalidating any transaction left by a failed rollback.

        Invalidation keeps the affected connection from returning to the pool.
        """
        if not self._read_only and session.in_transaction():
            await self._invalidate(session)
        await session.close()


class _CallerOwnedCommit:
    """Deliver queued work when an externally supplied session's root transaction ends."""

    def __init__(self, session: Session) -> None:
        self._pending = PostCommitChannel()
        self._committed = False
        event.listen(session, "after_commit", self._after_commit)
        event.listen(session, "after_transaction_end", self._after_transaction_end)

    @staticmethod
    def require_transaction_owner(session: AsyncSession) -> None:
        """Refuse sessions whose commit cannot settle the connection's transaction."""
        bind = session.get_bind()
        if (
            isinstance(bind, Connection)
            and bind.in_transaction()
            and (
                bind.in_nested_transaction()
                or session.sync_session.join_transaction_mode != "control_fully"
            )
        ):
            raise InvalidUse("the caller session must own its connection transaction")

    @classmethod
    def for_session(cls, session: AsyncSession) -> Self:
        """Reuse the delivery channel installed on this caller's session."""
        key = "loom_caller_owned_commit"
        delivery = session.info.get(key)
        if delivery is None:
            delivery = session.info[key] = cls(session.sync_session)
        return delivery

    def adopt(self, channel: PostCommitChannel) -> None:
        self._pending.adopt(channel)

    def _after_commit(self, session: Session) -> None:
        if not session.in_nested_transaction():
            self._committed = True

    def _after_transaction_end(self, session: Session, transaction: SessionTransaction) -> None:
        if transaction.parent is not None:
            return
        pending, self._pending = self._pending, PostCommitChannel()
        committed, self._committed = self._committed, False
        if committed and pending.has_actions:
            token = PostCommitChannel.bind_channel(None)
            try:
                with unscoped():
                    await_only(pending.drain(committed=True))
            finally:
                PostCommitChannel.reset_channel(token)


class SQLAlchemyUnitOfWorkFactory:
    """Factory that creates fresh :class:`SQLAlchemyUnitOfWork` instances.

    Register one instance in the DI container and inject it into
    :class:`~loom.core.engine.executor.UseCaseExecutor` at startup.

    Args:
        session_manager: Shared session manager used by all created UoWs.

    Example::

        factory = SQLAlchemyUnitOfWorkFactory(session_manager)
        executor = UseCaseExecutor(compiler, uow_factory=factory)
    """

    def __init__(self, session_manager: SessionManager) -> None:
        self._session_manager = session_manager

    def create(self) -> UnitOfWork:
        """Return a fresh, not-yet-begun :class:`UnitOfWork`.

        Returns:
            A new :class:`UnitOfWork` backed by the shared
            session manager.
        """
        return SQLAlchemyUnitOfWork(self._session_manager)
