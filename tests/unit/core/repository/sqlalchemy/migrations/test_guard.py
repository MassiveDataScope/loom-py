from __future__ import annotations

from types import SimpleNamespace

import pytest

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.rls.schema_guard import SchemaGuard
from loom.stores.sqlalchemy.scoped_ddl import ASSERT_SCHEMA, GUARD_FIRST
from tests.unit.core.repository.sqlalchemy.migrations.conftest import (
    StatementRecorder,
    StoreBuilder,
)


@pytest.fixture
def guard(build_store: StoreBuilder) -> SchemaGuard:
    return SchemaGuard.from_store(build_store(), read_only=False)


class TestSchemaGuard:
    def test_the_closing_assertion_resolves_the_guard_first(
        self, guard: SchemaGuard, connection: StatementRecorder
    ) -> None:
        guard.close_revision(SimpleNamespace(connection=connection), None, (), {})

        assert connection.statements == [GUARD_FIRST, ASSERT_SCHEMA]

    def test_a_wrong_landing_names_apply_bootstrap(
        self, guard: SchemaGuard, connection: StatementRecorder
    ) -> None:
        connection.row = ("someone", "public")

        with pytest.raises(ConfigError, match="apply_bootstrap") as raised:
            guard.require_migrator(connection)

        assert "loom schema bootstrap" not in str(raised.value)


class TestGuardedRun:
    def test_a_failed_run_skips_the_closing_reconciliation(
        self, guard: SchemaGuard, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        with pytest.raises(RuntimeError), guard.guarded_run(session):
            raise RuntimeError

        assert connection.statements == [GUARD_FIRST, "SELECT prepare_version_tables()"]

    def test_a_read_only_run_does_no_guard_work(
        self, build_store: StoreBuilder, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        with SchemaGuard.from_store(build_store(), read_only=True).guarded_run(session):
            pass

        assert connection.statements == []
