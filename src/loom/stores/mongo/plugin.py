"""The ``mongo`` store backend.

``pymongo`` is imported at module level: the persistence registry turns an
``ImportError`` at entry-point load into a ``ConfigError`` naming the
``loom-kernel[mongo]`` extra, and ``loom.stores.mongo`` itself stays
importable without the driver.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any, ClassVar, Literal

import msgspec
from pymongo import AsyncMongoClient

from loom.connections.mongo.client import build_async_mongo_client
from loom.core.config import ConfigContext
from loom.core.connections.mongo import MongoConnection, MongoPool
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ModelKeys
from loom.core.model.types import NonNegativeInt, PositiveInt
from loom.core.stores.catalog import StoreCapabilities, StoreKey, StoreSpec, store_binding
from loom.core.stores.database import PoolConfig
from loom.core.stores.plugin import StoreWiring
from loom.core.stores.profile import PoolDefaults, RuntimeProfile, StorePluginContext
from loom.stores.mongo.event import MongoEvent, MongoKey
from loom.stores.mongo.ids import (
    IdPolicy,
    ObjectIdPolicy,
    Uuid4IdPolicy,
)
from loom.stores.mongo.registry import build_mongo_repository_registration_module
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWorkFactory

_logger = logging.getLogger(__name__)

_ID_POLICIES: dict[str, type[IdPolicy]] = {"uuid4": Uuid4IdPolicy, "objectid": ObjectIdPolicy}


class MongoRepositoryPool(MongoPool, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Store pool overrides, resolved key by key against the runtime profile."""

    max_overflow: NonNegativeInt | None = None
    recycle: PositiveInt | None = None
    pre_ping: bool | None = None

    def resolve(self, profile: RuntimeProfile) -> PoolDefaults:
        """Use the same store-over-profile precedence as SQLAlchemy."""
        return PoolConfig(
            size=self.size,
            max_overflow=self.max_overflow,
            timeout=self.timeout,
            recycle=self.recycle,
            pre_ping=self.pre_ping,
        ).resolve(profile)


class MongoRepositoryConfig(MongoConnection, frozen=True, kw_only=True):
    """A ``mongo`` store section: the Mongo connection plus how the repository uses it.

    Every key of :class:`~loom.core.connections.MongoConnection` applies, as
    in every other context reading MongoDB.

    Args:
        transactions: Run each unit of work in a multi-document transaction.
        collections: Collection name per model, overriding the derived one.
        id: Identifier policy of the documents.
    """

    transactions: bool = False
    collections: dict[str, str] = {}
    id: Literal["uuid4", "objectid"] = "uuid4"
    pool: MongoRepositoryPool = msgspec.field(default_factory=MongoRepositoryPool)


class MongoStorePlugin:
    """Backend for ``stores.<name>.backend: mongo``.

    Reads the section of the store it serves and ``stores.settings.cursors``,
    opens one async client shared by the unit of work and every repository,
    binds each model to a collection of the configured database and closes
    the client at shutdown. Pool keys resolve against the entry-point profile;
    ``pre_ping`` is ignored because pymongo has no equivalent.
    """

    name: ClassVar[str] = "mongo"
    repository_type: ClassVar[type[Any]] = MongoRepository

    def capabilities(self, spec: StoreSpec) -> StoreCapabilities:
        """Describe the store, resolving only its ``transactions`` key, never its connection."""
        transactional = spec.config.section_or_default(f"{spec.path}.transactions", bool, False)
        return StoreCapabilities(can_serve_models=True, is_transactional=transactional)

    def build(
        self,
        ctx: ConfigContext,
        models: Sequence[type[BaseModel]],
        context: StorePluginContext,
    ) -> StoreWiring:
        """Build the Mongo wiring for the discovered models.

        Args:
            ctx: Configuration context holding the ``stores.settings.cursors`` section.
            models: Models whose repositories the DI module registers.
            context: The catalog, store and entry-point pool defaults.

        Returns:
            The Mongo wiring.

        Raises:
            ConfigError: When the store's section is missing, names
                another backend, holds a retired key or is invalid, or
                ``stores.settings.cursors`` cannot build a cursor codec.
        """
        spec = context.catalog.served_by(self.name, context.store)
        mongo_cfg = spec.decode(MongoRepositoryConfig)
        cursor_codec = context.cursor_codec
        pool = mongo_cfg.pool.resolve(context.profile)
        client_cfg = msgspec.structs.replace(
            mongo_cfg,
            pool=MongoRepositoryPool(size=pool.size + pool.max_overflow, timeout=pool.timeout_s),
        )
        client = build_async_mongo_client(
            client_cfg,
            tz_aware=True,
            minPoolSize=0,
            maxIdleTimeMS=pool.recycle_s * 1000,
        )
        binding = _MongoStoreBinding(client, spec.key)
        return StoreWiring(
            uow_factory=binding.unit_of_work_factory(mongo_cfg),
            repo_registration_module=binding.with_sessions(
                build_mongo_repository_registration_module(
                    client[mongo_cfg.database],
                    models,
                    collections=mongo_cfg.collections,
                    id_policy=_ID_POLICIES[mongo_cfg.id](),
                    session_provider=binding.sessions,
                    cursor_codec=cursor_codec,
                    store=spec.key,
                    repository_type=self.repository_type,
                )
            ),
            lifespan_init=binding.lifespan,
            prepare_models=self._prepare_models,
            readiness=binding.readiness,
        )

    @staticmethod
    def _prepare_models(models: Sequence[type[BaseModel]]) -> None:
        """Validate each model's derived-key declaration before registering repositories."""
        for model in models:
            ModelKeys.derived_key(model)


class _MongoStoreBinding:
    """Own the client and sessions shared by one build's store callbacks."""

    def __init__(self, client: AsyncMongoClient[Any], store: StoreKey) -> None:
        self._client = client
        self.sessions = MongoSessions(client, store)

    def unit_of_work_factory(self, config: MongoRepositoryConfig) -> MongoUnitOfWorkFactory:
        """Select and log the configured transaction mode for this store."""
        _logger.info(
            MongoEvent.UNIT_OF_WORK_CHOSEN, extra={MongoKey.TRANSACTIONS: config.transactions}
        )
        if config.transactions:
            return MongoUnitOfWorkFactory.transactional(self._client, self.sessions.store)
        return MongoUnitOfWorkFactory.without_transactions()

    def with_sessions(
        self, module: Callable[[LoomContainer], None]
    ) -> Callable[[LoomContainer], None]:
        """Register the store's :class:`MongoSessions` next to its repositories."""

        def register(container: LoomContainer) -> None:
            module(container)
            container.register_instance(
                store_binding(MongoSessions, self.sessions.store), self.sessions
            )

        return register

    async def readiness(self) -> bool:
        """Probe the server with ``ping``.

        Any failure is logged with its traceback and reported as not ready.
        """
        try:
            await self._client.admin.command("ping")
        except Exception:
            _logger.warning(MongoEvent.READINESS_PROBE_FAILED, exc_info=True)
            return False
        return True

    @asynccontextmanager
    async def lifespan(self) -> AsyncGenerator[None]:
        """Close the store's client when the lifespan ends."""
        try:
            yield
        finally:
            await self._client.close()


__all__ = ["MongoStorePlugin", "MongoRepositoryConfig"]
