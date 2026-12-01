from __future__ import annotations

from types import SimpleNamespace

import pytest

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.scoped_ddl import ASSERT_SCHEMA, GUARD_FIRST


@pytest.fixture
def guard(build_store) -> SchemaGuard:
    return SchemaGuard.from_store(build_store(), read_only=False)


class TestSchemaGuard:
    def test_the_closing_assertion_resolves_the_guard_first(self, guard, connection) -> None:
        guard.close_revision(SimpleNamespace(connection=connection), None, (), {})

        assert connection.statements == [GUARD_FIRST, ASSERT_SCHEMA]

    def test_a_wrong_landing_names_apply_bootstrap(self, guard, connection) -> None:
        connection.row = ("someone", "public")

        with pytest.raises(ConfigError, match="apply_bootstrap") as raised:
            guard.require_migrator(connection)

        assert "loom schema bootstrap" not in str(raised.value)
