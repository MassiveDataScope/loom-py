"""DI module registering Mongo repositories for the discovered models.

Mirrors :mod:`loom.stores.dynamodb.registry`: every model is bound
to a collection of one shared database. The collection is named by the
model's ``__tablename__``, the same source the SQL backends use for the
table, unless ``stores.<name>.collections`` maps the model's class name
to another one.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, LoomStruct
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import store_binding
from loom.core.stores.repository import (
    CursorCodec,
    RepositoryBuildContext,
    RepositoryRegistrationModule,
)
from loom.stores.mongo.collection import MongoCollection
from loom.stores.mongo.ids import IdPolicy
from loom.stores.mongo.repository import RepositoryCollection
from loom.stores.mongo.uow import MongoSessions


class MongoDatabase(Protocol):
    """The subset of ``AsyncDatabase`` the registration module drives."""

    def __getitem__(self, name: str) -> RepositoryCollection: ...


@dataclass(frozen=True)
class MongoRepositoryBuilder:
    """Repository builder for Mongo-backed models.

    Builds ``context.repository_type`` over the collection bound to the model:
    ``MongoRepository`` for a default model, the registered subclass otherwise.
    Install its registration module so every repository shares the database,
    id policy, sessions and cursor codec.

    Args:
        database: Shared database the collections are taken from.
        collections: Per-model collection overrides keyed by class name; a
            model without one is bound to its ``__tablename__``.
        id_policy: Strategy minting and converting primary keys.
        sessions: Provides the store's active client session, if any.
        cursor_codec: Shared codec that issues and verifies cursor tokens: the
            one the registration module registered. A builder built by hand
            with another codec skips the deployed-environment refusal of an
            opt-out that ``CursorCodec.register_in`` applies.
    """

    database: MongoDatabase
    collections: Mapping[str, str]
    id_policy: IdPolicy
    sessions: MongoSessions
    cursor_codec: CursorCodec

    def __call__(self, context: RepositoryBuildContext, /) -> Any:
        """Build ``context.repository_type`` for ``context.model``."""
        model = context.model
        collection = self.collections.get(model.__name__, ModelDeclaration(model).table_name)
        return context.repository_type(
            model,
            self.database[collection],
            id_policy=self.id_policy,
            session_provider=self.sessions,
            cursor_codec=self.cursor_codec,
        )

    def register_dependencies(self, container: LoomContainer) -> None:
        """Register the application's cursor codec, then the store's sessions."""
        self.cursor_codec.register_in(container)
        container.register_instance(
            store_binding(MongoSessions, self.sessions.store), self.sessions
        )

    def registration_module(
        self,
        models: Sequence[type[BaseModel]],
        *,
        repository_type: type[Any],
        logical_models: Sequence[type[LoomStruct]] = (),
    ) -> RepositoryRegistrationModule:
        """Build the DI module for the store's dependencies and repository bindings.

        A builder already registered for the store takes precedence.

        Args:
            models: Persistible models to register repositories for.
            repository_type: The default repository class and the family whose
                registered subclasses use the store's builder by default.
            logical_models: Extra models with explicit repository registrations.

        Raises:
            ConfigError: If a bound model declares stored names, which the
                repository does not apply.
        """
        module = RepositoryRegistrationModule.for_store(
            models=models,
            explicit_models=logical_models,
            builder=self,
            repository_type=repository_type,
            store=self.sessions.store,
            dependencies=self.register_dependencies,
        )
        MongoCollection.require_field_names([spec.registration.model for spec in module.specs])
        return module


__all__ = [
    "MongoDatabase",
    "MongoRepositoryBuilder",
]
