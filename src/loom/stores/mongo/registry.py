"""DI module registering Mongo repositories for the discovered models.

Mirrors :mod:`loom.stores.dynamodb.registry`: every model is bound
to a collection of one shared database. The collection is named by the
model's ``__tablename__``, the same source the SQL backends use for the
table, unless ``stores.<name>.collections`` maps the model's class name
to another one.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from loom.core.di.container import LoomContainer
from loom.core.errors import InvalidType
from loom.core.model import BaseModel
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import StoreKey
from loom.core.stores.repository import (
    CursorCodec,
    RepositoryBuildContext,
)
from loom.core.stores.repository import (
    build_repository_registration_module as build_main_repository_module,
)
from loom.core.stores.repository.cursor import register_cursor_codec
from loom.core.stores.repository.registry import RepositoryRegistration
from loom.stores.mongo.ids import IdPolicy
from loom.stores.mongo.repository import (
    MongoCollection,
    MongoRepository,
    SessionProvider,
)


class MongoDatabase(Protocol):
    """The subset of ``AsyncDatabase`` the registration module drives."""

    def __getitem__(self, name: str) -> MongoCollection: ...


def collection_name(model: type, collections: Mapping[str, str]) -> str:
    """Return the collection ``model`` is bound to.

    Args:
        model: Loom model bound to a collection.
        collections: Per-model overrides keyed by class name.

    Returns:
        The override for ``model.__name__`` when present, else its ``__tablename__``.
    """
    return collections.get(model.__name__, ModelDeclaration(model).table_name())


@dataclass(frozen=True)
class MongoDefaultRepositoryBuilder:
    """Default repository builder for Mongo-backed models.

    Register it via the DI module rather than constructing it directly so
    every repository shares the database, id policy, session provider and
    cursor codec.

    Args:
        database: Shared database the collections are taken from.
        collections: Per-model collection overrides keyed by class name.
        id_policy: Strategy minting and converting primary keys.
        session_provider: Returns the active client session, or ``None``.
        cursor_codec: Shared codec that issues and verifies cursor tokens: the
            one the registration module registered. A builder built by hand
            with another codec skips the deployed-environment refusal of an
            opt-out that ``register_cursor_codec`` applies.
    """

    database: MongoDatabase
    collections: Mapping[str, str]
    id_policy: IdPolicy
    session_provider: SessionProvider
    cursor_codec: CursorCodec

    def __call__(self, context: RepositoryBuildContext) -> Any:
        if not issubclass(context.model, BaseModel):
            raise InvalidType(
                "MongoDefaultRepositoryBuilder cannot build a repository "
                f"for non-persistible type {context.model.__qualname__}"
            )
        return self.build(MongoRepository, context.model)

    def build(self, repository_type: type[MongoRepository[Any, Any]], model: type) -> Any:
        """Instantiate ``repository_type`` over the collection bound to ``model``."""
        return repository_type(
            model,
            self.database[collection_name(model, self.collections)],
            id_policy=self.id_policy,
            session_provider=self.session_provider,
            cursor_codec=self.cursor_codec,
        )


def build_mongo_repository_registration_module(
    database: MongoDatabase,
    models: Sequence[type[BaseModel]],
    *,
    collections: Mapping[str, str],
    id_policy: IdPolicy,
    session_provider: SessionProvider,
    cursor_codec: CursorCodec,
    store: StoreKey,
    logical_models: Sequence[type[Any]] = (),
) -> Callable[[LoomContainer], None]:
    """Build a DI module that registers Mongo repositories and capability bindings.

    The module registers a ``DefaultRepositoryBuilder`` bound to the shared
    database under ``store_binding(DefaultRepositoryBuilder, store)`` unless
    one is already registered there, so a deployment may swap the builder. It registers
    ``cursor_codec`` as the application's one ``CursorCodec`` too, raising
    ``ConfigError`` when another is already registered, so a custom builder
    or a service paginating by hand resolves the codec the repositories sign
    with.

    Args:
        database: Shared database the collections are taken from.
        models: Persistible models to register repositories for.
        collections: Per-model collection overrides keyed by class name.
        id_policy: Strategy minting and converting primary keys.
        session_provider: Returns the active client session, or ``None``.
        cursor_codec: Codec that issues and verifies cursor tokens.
        store: Key of the store the repositories belong to.
        logical_models: Extra models with explicit ``repository_for`` registrations.
    """
    builder = MongoDefaultRepositoryBuilder(
        database=database,
        collections=collections,
        id_policy=id_policy,
        session_provider=session_provider,
        cursor_codec=cursor_codec,
    )

    def _registered_builder(
        context: RepositoryBuildContext,
        registration: RepositoryRegistration,
    ) -> Any:
        if registration.builder is not None:
            return registration.builder(context)
        repository_type = registration.repository_type
        if not isinstance(repository_type, type):
            raise InvalidType(
                "Repository registration for "
                f"{registration.model.__qualname__} must use a class type."
            )
        if issubclass(repository_type, MongoRepository):
            return builder.build(repository_type, context.model)
        return repository_type()

    register = build_main_repository_module(
        models=models,
        explicit_models=logical_models,
        build_registered_repository=_registered_builder,
        default_repository_type=MongoRepository,
        default_builder=builder,
        store=store,
    )

    def _register_with_database(container: LoomContainer) -> None:
        register_cursor_codec(container, cursor_codec)
        register(container)

    return _register_with_database


__all__ = [
    "MongoDatabase",
    "MongoDefaultRepositoryBuilder",
    "build_mongo_repository_registration_module",
    "collection_name",
]
