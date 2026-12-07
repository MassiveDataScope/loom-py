from __future__ import annotations

import inspect
import logging
import sys
from collections.abc import Awaitable, Callable
from functools import partial, wraps
from typing import Any, ClassVar, Concatenate, Generic, ParamSpec, TypeVar, cast

from sqlalchemy.ext.asyncio import AsyncSession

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
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.mixins import (
    SQLAlchemyDeleteMixin,
    SQLAlchemyReadMixin,
    SQLAlchemyWriteMixin,
)
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork

if sys.version_info >= (3, 14):
    from annotationlib import Format

P = ParamSpec("P")
R = TypeVar("R")

_log = logging.getLogger(__name__)


def with_session_scope(
    *, write: bool
) -> Callable[
    [Callable[Concatenate[Any, AsyncSession, P], Awaitable[R]]],
    Callable[Concatenate[Any, P], Awaitable[R]],
]:
    """Run a repository method with its store enlisted and inject its session.

    Nested calls in the same task share the enlisted session. Where the
    invocation permits opening a session, a writer owns a unit of work and
    commits on success. A reader holds one session until the method returns
    and refuses Loom writes during the hold.

    Args:
        write: Whether the method writes, checked against the execution's
            declared stores and recorded for commit ordering when it joins.

    Raises:
        TypeError: When the decorated method receives a ``session=`` keyword.
    """

    def decorate(
        method: Callable[Concatenate[Any, AsyncSession, P], Awaitable[R]],
    ) -> Callable[Concatenate[Any, P], Awaitable[R]]:
        @wraps(method)
        async def wrapper(
            self: SQLAlchemyRepository[Any, Any], /, *args: P.args, **kwargs: P.kwargs
        ) -> R:
            if "session" in kwargs:
                raise TypeError("unexpected keyword argument 'session'")
            async with SQLAlchemyUnitOfWork.session_scope(
                self.session_manager, write=write
            ) as session:
                return await method(self, session, *args, **kwargs)

        if sys.version_info >= (3, 14):
            signature_of = partial(inspect.signature, annotation_format=Format.FORWARDREF)
        else:
            signature_of = inspect.signature
        public = signature_of(partial(cast(Callable[..., Awaitable[R]], method), None, None))
        receiver = next(iter(signature_of(method).parameters.values()))
        if receiver.kind != inspect.Parameter.VAR_POSITIONAL:
            receiver = receiver.replace(kind=inspect.Parameter.POSITIONAL_ONLY)
            public = public.replace(parameters=(receiver, *public.parameters.values()))
        cast(Any, wrapper).__signature__ = public
        return wrapper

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
        """Whether a read would run inside the session of its store's participant.

        True while the store is enlisted in the current invocation: the
        session was opened by the caller, dies when the caller unwinds, and
        holds writes only that caller can see.  False when the repository
        would open and close a session of its own for the call.

        Implements
        :class:`~loom.core.stores.repository.session_scope.SupportsCallerScopedSession`.

        Returns:
            ``True`` when the store's participant holds a session.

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
