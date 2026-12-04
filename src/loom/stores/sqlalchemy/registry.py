from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.errors import InvalidType
from loom.core.model import BaseModel
from loom.core.stores.catalog import store_binding
from loom.core.stores.repository import (
    CursorCodec,
    RepositoryBuildContext,
    RepositoryRegistrationModule,
)
from loom.core.stores.repository.cursor import register_cursor_codec
from loom.core.stores.repository.registry import (
    RepositoryRegistration,
    RepositoryToken,
    get_repository_registration,
    repository_for,
)
from loom.stores.sqlalchemy.session_manager import SessionManager

__all__ = [
    "RepositoryRegistration",
    "RepositoryToken",
    "SQLAlchemyRepositoryBuilder",
    "build_sqlalchemy_repository_registration_module",
    "get_repository_registration",
    "repository_for",
]


@dataclass(frozen=True)
class SQLAlchemyRepositoryBuilder:
    """Repository builder for SQLAlchemy-backed models.

    Builds ``context.repository_type`` over the shared ``SessionManager`` and
    ``CursorCodec``: ``SQLAlchemyRepository`` for a default model, the
    registered subclass otherwise.  The bootstrap and any other
    infrastructure layer must not construct this class directly; register it
    via the DI module so that both singletons are shared across all
    repositories.

    Args:
        session_manager: Shared SQLAlchemy session manager.
        cursor_codec: Shared codec that issues and verifies cursor tokens: the
            one the registration module registered. A builder built by hand
            with another codec skips the deployed-environment refusal of an
            opt-out that ``register_cursor_codec`` applies.
    """

    session_manager: SessionManager
    cursor_codec: CursorCodec

    def __call__(self, context: RepositoryBuildContext, /) -> Any:
        """Build ``context.repository_type`` for ``context.model``.

        Raises:
            InvalidType: When the model is not a persistible ``BaseModel``.
        """
        if not issubclass(context.model, BaseModel):
            raise InvalidType(
                f"SQLAlchemyRepositoryBuilder cannot build a repository "
                f"for non-persistible type {context.model.__qualname__}"
            )
        return context.repository_type(
            session_manager=self.session_manager,
            model=context.model,
            cursor_codec=self.cursor_codec,
        )


def register_session_manager(container: LoomContainer, session_manager: SessionManager) -> None:
    """Register *session_manager* under its store's key (see :func:`store_binding`)."""
    container.register(
        store_binding(SessionManager, session_manager.store),
        lambda: session_manager,
        scope=Scope.APPLICATION,
    )


def build_sqlalchemy_repository_registration_module(
    session_manager: SessionManager,
    models: Sequence[type[BaseModel]],
    *,
    cursor_codec: CursorCodec,
    repository_type: type[Any],
    logical_models: Sequence[type[Any]] = (),
) -> Callable[[LoomContainer], None]:
    """Build a DI module that registers model repositories and their capability bindings.

    The module self-declares its infrastructure dependencies: it registers
    ``SessionManager``, ``CursorCodec`` and ``RepositoryBuilder`` in the
    container so that the bootstrap does not need to know about SQLAlchemy
    internals, and a service paginating by hand resolves the codec the
    repositories sign with. ``cursor_codec`` is the application's one codec: the
    module raises ``ConfigError`` when another is already registered. A custom
    ``builder`` builds its repository with that codec too: resolve
    ``CursorCodec`` from ``context.container``.

    ``repository_type`` is the class default models are built as; the
    store's builder also builds every registered subclass of it that declares
    no ``builder``.

    To swap the store's builder, register your own under
    ``store_binding(RepositoryBuilder, store)`` *before* loading this
    module — the module will not overwrite an existing registration. It then
    builds the default and the registered repositories of the family.
    """

    register = RepositoryRegistrationModule.for_store(
        models=models,
        explicit_models=logical_models,
        builder=SQLAlchemyRepositoryBuilder(
            session_manager=session_manager, cursor_codec=cursor_codec
        ),
        repository_type=repository_type,
        store=session_manager.store,
    )

    def _register_with_session(container: LoomContainer) -> None:
        register_session_manager(container, session_manager)
        register_cursor_codec(container, cursor_codec)
        register(container)

    return _register_with_session
