"""A store whose ``url`` is ``${secrets:<name>}``: the address is read from the secret."""

from __future__ import annotations

from typing import cast

import pytest
from sqlalchemy.pool import QueuePool, StaticPool

from loom.core.config import ConfigError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from tests.helpers.persistence import build_backend

from .conftest import SecretStoreAt

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"
_SQLITE_IN_MEMORY = "sqlite+aiosqlite:///"


class TestStorePluginAtSecretAddress:
    async def test_a_sqlite_store_opens_and_answers(self, secret_store_at: SecretStoreAt) -> None:
        wiring = build_backend(SQLAlchemyStorePlugin(), secret_store_at(_SQLITE_IN_MEMORY))

        assert wiring.readiness is not None
        async with wiring.lifespan_init():
            assert await wiring.readiness() is True

    async def test_an_external_postgres_store_scopes_its_sessions(
        self, secret_store_at: SecretStoreAt
    ) -> None:
        ctx = secret_store_at(_POSTGRES, schema={"mode": "external"})

        wiring = build_backend(SQLAlchemyStorePlugin(), ctx)

        manager = cast(SQLAlchemyUnitOfWorkFactory, wiring.uow_factory)._session_manager
        try:
            assert manager.has_session_settings is True
        finally:
            await manager.close()


class TestRdsIamAtSecretAddress:
    def test_the_login_is_checked_in_the_secret_s_address(
        self, secret_store_at: SecretStoreAt
    ) -> None:
        ctx = secret_store_at(_POSTGRES, rds_iam={})

        with pytest.raises(ConfigError, match="rds_iam signs the password"):
            DatabaseConfig.load(ctx, DEFAULT_STORE)


class TestSessionManagerAtSecretAddress:
    async def test_an_in_memory_sqlite_keeps_its_static_pool(
        self, secret_store_at: SecretStoreAt
    ) -> None:
        config = DatabaseConfig.load(secret_store_at(_SQLITE_IN_MEMORY), DEFAULT_STORE)

        manager = SessionManager.build(config, SERVER_PROFILE, database=DEFAULT_STORE)

        try:
            assert isinstance(manager.engine.sync_engine.pool, StaticPool)
        finally:
            await manager.close()

    async def test_a_postgres_store_takes_a_queue_pool_and_session_settings(
        self, secret_store_at: SecretStoreAt
    ) -> None:
        config = DatabaseConfig.load(secret_store_at(_POSTGRES), DEFAULT_STORE)

        manager = SessionManager.build(
            config, SERVER_PROFILE, database=DEFAULT_STORE, session_settings=lambda: None
        )

        try:
            assert isinstance(manager.engine.sync_engine.pool, QueuePool)
            assert manager.has_session_settings is True
        finally:
            await manager.close()
