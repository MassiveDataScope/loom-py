from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial, wraps
from typing import (
    Any,
    Concatenate,
    ParamSpec,
    Protocol,
    TypeVar,
    cast,
    runtime_checkable,
)

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import (
    InternalError,
    InvalidType,
    PostCommitError,
    StoresNotCommittedError,
)
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.scope import InvocationScope
from loom.core.symbols import qualified_name
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork


@runtime_checkable
class SupportsPostCommit(Protocol):
    """Protocol for objects that react to committed transactions."""

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None: ...


T = TypeVar("T")
P = ParamSpec("P")

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _TransactionalCall:
    """One call of a ``@transactional`` method: the object it runs on and the method's name."""

    owner: Any
    method_name: str

    @property
    def log_fields(self) -> dict[str, Any]:
        """The fields that identify the call in every log record."""
        return {
            SqlalchemyKey.OWNER: self.owner.__class__.__name__,
            SqlalchemyKey.METHOD: self.method_name,
        }

    def reject_repository_owner(self) -> None:
        """Refuse a method of a repository.

        Raises:
            InvalidType: If the owner is a repository.
        """
        from loom.stores.sqlalchemy.repository import SQLAlchemyRepository

        if isinstance(self.owner, SQLAlchemyRepository):
            raise InvalidType(
                "@transactional is intended for service/orchestrator boundaries, "
                "not repository methods.",
            )

    def require_session_manager(self) -> Any:
        """Return the session manager of the owner.

        Raises:
            InvalidType: If the owner has none with a ``session()`` context manager.
        """
        session_manager = getattr(self.owner, "session_manager", None)
        if session_manager is None or not callable(getattr(session_manager, "session", None)):
            raise InvalidType(
                f"{self.owner.__class__.__name__} must have a 'session_manager' attribute "
                f"with a .session() context manager to use @transactional.",
            )
        return session_manager

    def enqueue_hooks(self, channel: PostCommitChannel, events: tuple[MutationEvent, ...]) -> None:
        """Enqueue in *channel* the hook of the owner, then of its attributes, with *events*."""
        dependencies = (value for value in vars(self.owner).values() if value is not self.owner)
        for hook in (self.owner, *dependencies):
            if isinstance(hook, SupportsPostCommit):
                channel.enqueue(partial(hook.on_transaction_committed, events))


def transactional(
    method: Callable[Concatenate[Any, P], Awaitable[T]],
) -> Callable[Concatenate[Any, P], Awaitable[T]]:
    """Create a single transaction boundary for service/orchestrator use cases.

    Inside an open invocation scope (a use case the executor runs, an outer
    ``@transactional`` call) the method joins the participant of its owner's
    store and nothing else happens: the invocation commits it and runs the
    post-commit actions. Outside one, the method runs in an invocation of
    its owner's store alone (:class:`~loom.core.stores.uow.scope.TransactionalUnitOfWork`),
    which commits on return and rolls back on any exception; once it
    committed, ``on_transaction_committed(pending)`` runs on the owner and on
    its :class:`SupportsPostCommit` attributes, after the cache invalidations.

    Args:
        method: Async method of an object exposing ``session_manager``.

    Returns:
        The wrapped method.

    Raises:
        InvalidType: If applied to a repository method or the owner has no
            ``session_manager`` with a ``session()`` context manager.
        ScopeOwnershipError: Inside a scope this task does not own (a
            ``gather`` child).
        ForeignSessionError: Inside a scope where the owner's store is
            enlisted with another session manager.
        UndeclaredStoreWrite: Inside a scope where the owner's store is not
            enlisted, or the running execution did not declare it.
        PostCommitError: If a hook failed after the commit.
    """

    own_name = getattr(method, "__name__", None)
    method_name = (
        own_name if isinstance(own_name, str) else qualified_name(method).rsplit(".", 1)[-1]
    )

    @wraps(method)
    async def wrapper(self: Any, *args: Any, **kwargs: Any) -> T:
        call = _TransactionalCall(self, method_name)
        call.reject_repository_owner()
        manager = call.require_session_manager()
        scope = InvocationScope.find_current()
        if scope is not None and not scope.closed:
            scope.require_enlisted(manager.store, manager)
            _log.debug(SqlalchemyEvent.TRANSACTION_SESSION_REUSED, extra=call.log_fields)
            return await method(self, *args, **kwargs)

        try:
            async with SQLAlchemyUnitOfWork(manager):
                scope = InvocationScope.find_current()
                if scope is None or scope.post_commit is None:
                    raise InternalError("A unit of work opens a scope with a post-commit queue.")
                scope.mutations = []
                result = await method(self, *args, **kwargs)
                pending = tuple(scope.mutations)
                call.enqueue_hooks(scope.post_commit, pending)
        except (PostCommitError, StoresNotCommittedError):
            raise
        except Exception:
            _log.exception(SqlalchemyEvent.TRANSACTION_ROLLED_BACK, extra=call.log_fields)
            raise
        _log.info(
            SqlalchemyEvent.TRANSACTION_COMMITTED,
            extra={**call.log_fields, SqlalchemyKey.MUTATION_COUNT: len(pending)},
        )
        return result

    return cast(Callable[Concatenate[Any, P], Awaitable[T]], wrapper)
