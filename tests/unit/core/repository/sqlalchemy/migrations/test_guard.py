from __future__ import annotations

from types import SimpleNamespace

import pytest
from sqlalchemy import MetaData

from loom.core.config import ConfigError
from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.rls import BootstrapConfig, DatabaseRoles, SchemaNames
from loom.stores.sqlalchemy.scoped_ddl import ASSERT_SCHEMA, GUARD_FIRST


@pytest.fixture
def guard() -> SchemaGuard:
    store = StoreSchema(
        models=(),
        metadata=MetaData(),
        database=DatabaseConfig(url=Dsn("postgresql+asyncpg://u:p@localhost/db")),
        bootstrap=BootstrapConfig(
            schema="app",
            roles=DatabaseRoles(owner="owner", migrator="migrator"),
            database_users={},
            names=SchemaNames.derived("app"),
        ),
        scoped={},
        scope_sources={},
    )
    return SchemaGuard.from_store(store, read_only=False)


class TestSchemaGuard:
    def test_the_closing_assertion_resolves_the_guard_first(self, guard, connection) -> None:
        guard.close_revision(SimpleNamespace(connection=connection), None, (), {})

        assert connection.statements == [GUARD_FIRST, ASSERT_SCHEMA]

    def test_a_wrong_landing_names_apply_bootstrap(self, guard, connection) -> None:
        connection.row = ("someone", "public")

        with pytest.raises(ConfigError, match="apply_bootstrap") as raised:
            guard.require_migrator(connection)

        assert "loom schema bootstrap" not in str(raised.value)
