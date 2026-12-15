from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, LoomStruct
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
    "get_repository_registration",
    "repository_for",
]


@dataclass(frozen=True)
class SQLAlchemyRepositoryBuilder:
    """Repository builder for SQLAlchemy-backed models.

    Builds ``context.repository_type`` over the shared ``SessionManager`` and
    ``CursorCodec``: ``SQLAlchemyRepository`` for a default model, the
    registered subclass otherwise. Install its registration module so every
    repository shares the session manager and cursor codec.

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
        """Build ``context.repository_type`` for ``context.model``."""
        return context.repository_type(
            session_manager=self.session_manager,
            model=context.model,
            cursor_codec=self.cursor_codec,
        )

    def register_dependencies(self, container: LoomContainer) -> None:
        """Register the store's session manager, then the application's cursor codec."""
        self.session_manager.register(container)
        register_cursor_codec(container, self.cursor_codec)

    def registration_module(
        self,
        models: Sequence[type[BaseModel]],
        *,
        repository_type: type[Any],
        logical_models: Sequence[type[LoomStruct]] = (),
    ) -> RepositoryRegistrationModule:
        """Build the DI module for the store's dependencies and repository bindings.

        A builder already registered for the store takes precedence. The
        cursor codec is the application's one: installing the module raises
        ``ConfigError`` when another is already registered.

        Args:
            models: Persistible models to register repositories for.
            repository_type: The default repository class and the family whose
                registered subclasses use the store's builder by default.
            logical_models: Extra models with explicit repository registrations.
        """
        return RepositoryRegistrationModule.for_store(
            models=models,
            explicit_models=logical_models,
            builder=self,
            repository_type=repository_type,
            store=self.session_manager.store,
            dependencies=self.register_dependencies,
        )
