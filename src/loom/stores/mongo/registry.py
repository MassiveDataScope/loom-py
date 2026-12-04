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
    RepositoryRegistrationModule,
)
from loom.core.stores.repository.cursor import register_cursor_codec
from loom.stores.mongo.ids import IdPolicy
from loom.stores.mongo.repository import MongoCollection, SessionProvider


class MongoDatabase(Protocol):
    """The subset of ``AsyncDatabase`` the registration module drives."""

    def __getitem__(self, name: str) -> MongoCollection: ...


@dataclass(frozen=True)
class MongoRepositoryBuilder:
    """Repository builder for Mongo-backed models.

    Builds ``context.repository_type`` over the collection bound to the model:
    ``MongoRepository`` for a default model, the registered subclass otherwise.
    Register it via the DI module rather than constructing it directly so
    every repository shares the database, id policy, session provider and
    cursor codec.

    Args:
        database: Shared database the collections are taken from.
        collections: Per-model collection overrides keyed by class name; a
            model without one is bound to its ``__tablename__``.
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

    def __call__(self, context: RepositoryBuildContext, /) -> Any:
        """Build ``context.repository_type`` for ``context.model``.

        Raises:
            InvalidType: When the model is not a persistible ``BaseModel``.
        """
        model = context.model
        if not issubclass(model, BaseModel):
            raise InvalidType(
                "MongoRepositoryBuilder cannot build a repository "
                f"for non-persistible type {model.__qualname__}"
            )
        collection = self.collections.get(model.__name__, ModelDeclaration(model).table_name())
        return context.repository_type(
            model,
            self.database[collection],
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
    repository_type: type[Any],
    logical_models: Sequence[type[Any]] = (),
) -> Callable[[LoomContainer], None]:
    """Build a DI module that registers Mongo repositories and capability bindings.

    The module registers a ``RepositoryBuilder`` bound to the shared
    database under ``store_binding(RepositoryBuilder, store)`` unless
    one is already registered there, so a deployment may swap the builder;
    the swapped builder then builds the default and the registered
    repositories of the family. It registers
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
        repository_type: The class default models are built as; the store's
            builder also builds every registered subclass of it that declares
            no ``builder``.
        logical_models: Extra models with explicit ``repository_for`` registrations.
    """
    register = RepositoryRegistrationModule.for_store(
        models=models,
        explicit_models=logical_models,
        builder=MongoRepositoryBuilder(
            database=database,
            collections=collections,
            id_policy=id_policy,
            session_provider=session_provider,
            cursor_codec=cursor_codec,
        ),
        repository_type=repository_type,
        store=store,
    )

    def _register_with_database(container: LoomContainer) -> None:
        register_cursor_codec(container, cursor_codec)
        register(container)

    return _register_with_database


__all__ = [
    "MongoDatabase",
    "MongoRepositoryBuilder",
    "build_mongo_repository_registration_module",
]
