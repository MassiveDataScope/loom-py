from __future__ import annotations

from types import SimpleNamespace

import pytest

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import ASSERT_SCHEMA, GUARD_FIRST
from tests.unit.core.repository.sqlalchemy.migrations.conftest import (
    COMMIT,
    StatementRecorder,
    StoreBuilder,
)


def _guard(build_store: StoreBuilder, *, read_only: bool) -> SchemaGuard:
    return SchemaGuard.from_store(build_store(), read_only=read_only)


class TestSchemaGuard:
    def test_the_closing_assertion_resolves_the_guard_first(
        self, build_store: StoreBuilder, connection: StatementRecorder
    ) -> None:
        guard = _guard(build_store, read_only=False)

        guard.close_revision(SimpleNamespace(connection=connection), None, (), {})

        assert connection.statements == [GUARD_FIRST, ASSERT_SCHEMA]

    def test_a_wrong_landing_names_apply_bootstrap(
        self, build_store: StoreBuilder, connection: StatementRecorder
    ) -> None:
        connection.row = ("someone", "public")

        with pytest.raises(ConfigError, match="apply_bootstrap") as raised:
            _guard(build_store, read_only=False).require_migrator(connection)

        assert "loom schema bootstrap" not in str(raised.value)


class TestGuardedRun:
    def test_a_failed_run_skips_the_closing_reconciliation(
        self, build_store: StoreBuilder, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        guard = _guard(build_store, read_only=False)

        with pytest.raises(RuntimeError), guard.guarded_run(session):
            raise RuntimeError

        assert COMMIT not in connection.statements

    def test_a_read_only_run_does_no_guard_work(
        self, build_store: StoreBuilder, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        with _guard(build_store, read_only=True).guarded_run(session):
            pass

        assert connection.statements == []
