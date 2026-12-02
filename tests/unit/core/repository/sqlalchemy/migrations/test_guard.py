from __future__ import annotations

import pytest

from loom.stores.sqlalchemy.migrations.revision_line import StructureLine
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.scoped_ddl import GUARD_FIRST
from tests.unit.core.repository.sqlalchemy.migrations.conftest import (
    StatementRecorder,
    StoreBuilder,
)


@pytest.fixture
def guard(build_store: StoreBuilder) -> SchemaGuard:
    return SchemaGuard.from_store(build_store(), purpose=GuardPurpose.MIGRATIONS)


@pytest.fixture
def structure_line(build_store: StoreBuilder) -> StructureLine:
    return StructureLine(build_store(), read_only=False)


class TestGuardedRun:
    def test_a_failed_run_skips_the_closing_reconciliation(
        self,
        structure_line: StructureLine,
        guard: SchemaGuard,
        session: MigrationSession,
        connection: StatementRecorder,
    ) -> None:
        with pytest.raises(RuntimeError), structure_line.guarded_run(guard, session):
            raise RuntimeError

        assert connection.statements == [GUARD_FIRST, "SELECT prepare_version_tables()"]

    def test_a_read_only_run_does_no_guard_work(
        self,
        build_store: StoreBuilder,
        guard: SchemaGuard,
        session: MigrationSession,
        connection: StatementRecorder,
    ) -> None:
        read_only = StructureLine(build_store(), read_only=True)

        with read_only.guarded_run(guard, session):
            pass

        assert connection.statements == []
