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
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, ClassVar, Self

from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.errors import InvalidUse
from loom.core.stores.uow.abc import UnitOfWork, UowEvent
from loom.core.stores.uow.alone import EntersAlone
from loom.core.stores.uow.coordinator import CommitUncertain, Participant, PhysicalStore
from loom.core.stores.uow.scope import InvocationScope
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

    def __init__(self, session_manager: SessionManager) -> None:
        self._session_manager = session_manager
        self._store = session_manager.store
        self._session: AsyncSession | None = None
        self._session_cm: Any = None

    @classmethod
    def from_open_session(cls, manager: SessionManager, session: AsyncSession) -> Self:
        """Wrap the open session a read block lends to its store's repositories.

        The caller opened the session and closes it. This unit of work is
        registered only for the read block and its phases do not run.
        """
        unit = cls(manager)
        unit._session = session
        return unit

    @classmethod
    @asynccontextmanager
    async def session_scope(
        cls, manager: SessionManager, *, write: bool
    ) -> AsyncGenerator[AsyncSession]:
        """Yield the store's session with the store enlisted for this task.

        Join an existing participant without taking ownership of its session.
        If the checkpoint permits a new session, a writing block owns a unit
        of work and commits on success or rolls back on error. A reading block
        lends one session under a read-only frame and closes it without
        flushing or committing. A joined block adds no rollback boundary.

        Raises:
            ScopeOwnershipError: When another task owns the session.
            ForeignSessionError: When the store's participant cannot be joined.
            UndeclaredStoreWrite: When the execution did not declare the write.
            Conflict: For a constraint violation translated from SQLAlchemy.
            SystemError: For other integrity violations.
            StoresNotCommittedError: When settling an owned transaction
                produces an unconfirmed outcome.
            PostCommitError: When work queued after an owned commit fails.
            TimeoutError: When read cleanup exceeds its bound and the block
                succeeded.
        """
        joined = manager.joined_session(write=write)
        if joined is not None:
            async with translate_integrity_errors():
                yield joined
        elif write:
            async with cls(manager) as unit, translate_integrity_errors():
                assert unit.session is not None
                yield unit.session
        else:
            async with InvocationScope.owned_or_read_only() as scope, manager.session() as session:
                participant = Participant(manager.store, cls.from_open_session(manager, session))
                async with scope.holding(participant), translate_integrity_errors():
                    yield session

    async def begin(self) -> None:
        """Open a new ``AsyncSession``.

        Raises:
            InvalidUse: If :meth:`begin` has already been called without
                a matching :meth:`commit` or :meth:`rollback`.
        """
        if self._session is not None:
            raise InvalidUse("SQLAlchemyUnitOfWork.begin() called twice without commit/rollback")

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
        return self._session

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
        if self._session is None:
            raise InvalidUse("SQLAlchemyUnitOfWork.flush() called before begin()")
        await self._session.flush()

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
        if session.in_transaction():
            await self._invalidate(session)
        await session.close()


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
