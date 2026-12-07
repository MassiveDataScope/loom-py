from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial, wraps
from typing import Any, ClassVar, Generic, TypeVar, cast

from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.errors import ForeignSessionError
from loom.core.stores.repository import (
    BulkCreatable,
    Countable,
    Creatable,
    CursorCodec,
    Deletable,
    FieldReadable,
    IdT,
    Listable,
    OutputT,
    Readable,
    Updatable,
)
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.scope import current_scope
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.integrity import translate_integrity_errors
from loom.stores.sqlalchemy.mixins import (
    SQLAlchemyDeleteMixin,
    SQLAlchemyReadMixin,
    SQLAlchemyWriteMixin,
)
from loom.stores.sqlalchemy.session_manager import SessionManager, bare_url
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork

R = TypeVar("R")


_log = logging.getLogger(__name__)


def with_session_scope(
    *, write: bool
) -> Callable[[Callable[..., Awaitable[R]]], Callable[..., Awaitable[R]]]:
    """Run a repository method in its store's unit of work and inject its session.

    A method of an already enlisted store joins the caller's invocation.
    Otherwise the method opens an invocation for its store. Repositories
    sharing the session manager join that invocation in the owning task.
    A passed session remains under the caller's control.

    Args:
        write: Whether the method writes. A standalone read-only method
            refuses nested writes before they reach the driver.

    Example::

        class OrderRepository(SQLAlchemyRepository[Order, int]):
            @with_session_scope(write=True)
            async def archive(self, session: AsyncSession, order_id: int) -> None: ...
    """

    def decorate(method: Callable[..., Awaitable[R]]) -> Callable[..., Awaitable[R]]:
        @wraps(method)
        async def wrapper(
            self: SQLAlchemyRepository[Any, Any],
            *args: Any,
            session: AsyncSession | None = None,
            **kwargs: Any,
        ) -> R:
            return await self._run_scoped_method(
                partial(method, self, **kwargs), args, session=session, write=write
            )

        return cast(Callable[..., Awaitable[R]], wrapper)

    return decorate


class SQLAlchemyRepository(
    SQLAlchemyReadMixin[OutputT, IdT],
    SQLAlchemyWriteMixin[OutputT, IdT],
    SQLAlchemyDeleteMixin[OutputT, IdT],
    Readable[OutputT],
    FieldReadable[OutputT],
    Creatable[OutputT],
    BulkCreatable[OutputT],
    Updatable[OutputT],
    Deletable[OutputT],
    Listable[OutputT],
    Countable[OutputT],
    Generic[OutputT, IdT],
):
    """Base SQLAlchemy repository with context-aware session management.

    Pass ``model`` (a Struct-based ``BaseModel``) to ``__init__``; the
    repository uses the compiled SA class for queries and returns the
    Struct directly.

    Args:
        session_manager: Shared session manager.
        model: Model the repository serves.
        cursor_codec: Codec that issues and verifies cursor tokens; the
            backend builds one from ``stores.settings.cursors`` and shares it;
            a disabled codec refuses a cursor page.
            Cursors are bound to the row-level-security scope values of the
            caller when the session manager has them, to no scope otherwise.
            A codec passed here by hand skips the deployed-environment
            refusal of an opt-out that ``register_cursor_codec`` applies; a
            custom builder passes ``context.container.resolve(CursorCodec)``.
    """

    backend_name: ClassVar[str] = "sqlalchemy"

    def __init__(
        self,
        session_manager: SessionManager,
        model: type,
        *,
        cursor_codec: CursorCodec,
    ) -> None:
        self.session_manager = session_manager
        self.model = model
        self.cursor_codec = cursor_codec
        self._init_struct_model()

    def has_caller_scoped_session(self) -> bool:
        """Whether a read would reuse a session owned by its caller.

        An enlisted store's session can hold writes visible only to its caller.

        Implements
        :class:`~loom.core.stores.repository.session_scope.SupportsCallerScopedSession`.

        Returns:
            Whether the read reuses a caller-owned session.

        Raises:
            ScopeOwnershipError: See :attr:`SessionManager.active_session`.
        """
        return self.session_manager.active_session is not None

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        """Handle post-commit mutation events (cache invalidation hook)."""
        _log.debug(
            SqlalchemyEvent.REPOSITORY_TRANSACTION_COMMITTED,
            extra={SqlalchemyKey.MUTATION_COUNT: len(events)},
        )

    async def _run_scoped_method(
        self,
        method: Callable[..., Awaitable[R]],
        args: tuple[Any, ...],
        *,
        session: AsyncSession | None,
        write: bool,
    ) -> R:
        manager = self.session_manager
        scope = current_scope()
        if scope is not None:
            scope.require_owner()
            if manager.store in scope.participants:
                async with self._session_scope(session, write=write) as joined:
                    return await method(joined, *args)
            if write:
                scope.require_enlisted(manager.store, manager)
        if session is not None:
            self._require_own(session, None)
        unit_of_work = SQLAlchemyUnitOfWork(manager, read_only=not write, session=session)
        async with unit_of_work.invocation() as method_scope:
            if write:
                method_scope.mutations = []
            try:
                async with self._session_scope(write=write) as enlisted:
                    return await method(enlisted, *args)
            finally:
                if method_scope.mutations:
                    channel = method_scope.store_channel(manager.store)
                    if channel is not None:
                        pending = tuple(method_scope.mutations)
                        channel.enqueue(partial(self.on_transaction_committed, pending))

    def _require_own(self, session: AsyncSession, joined: AsyncSession | None) -> None:
        """Refuse *session* unless it is *joined*, or, with no participant, runs on this engine."""
        engine = session.get_bind().engine
        manager = self.session_manager
        if session is joined or (joined is None and engine is manager.engine.sync_engine):
            return
        raise ForeignSessionError.between(
            ForeignSessionError.side(manager.store, manager.target),
            ForeignSessionError.side(manager.store, "a session this invocation did not open")
            if joined is not None
            else f"another engine ({bare_url(engine.url)})",
        )

    @asynccontextmanager
    async def _session_scope(
        self, session: AsyncSession | None = None, *, write: bool
    ) -> AsyncGenerator[AsyncSession]:
        """Yield *session*, checked, or else :meth:`SessionManager.operation_session`'s.

        Either way an ``IntegrityError`` raised in the block becomes loom's
        error (:func:`~loom.stores.sqlalchemy.integrity.translate_integrity_errors`).

        Args:
            session: A session the caller already holds.
            write: Whether the operation writes; a write is checked and
                recorded for the commit order (:meth:`SessionManager.joined_session`).

        Raises:
            ScopeOwnershipError: See :meth:`SessionManager.joined_session`.
            ForeignSessionError: When *session* is not the participant's or,
                with no participant, comes from another engine; or see
                :meth:`SessionManager.joined_session`.
            UndeclaredStoreWrite: See :meth:`SessionManager.joined_session`.
        """
        if session is None:
            async with self.session_manager.operation_session(write=write) as own:
                yield own
            return
        joined = self.session_manager.joined_session(write=write)
        self._require_own(session, joined)
        async with translate_integrity_errors():
            yield session
