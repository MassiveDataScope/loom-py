"""Startup refuses an audited application the database cannot serve (FR-018, SC-002)."""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.model.scoped import ScopedTables
from loom.core.stores.database import SchemaConfig
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from loom.testing import make
from tests.helpers.persistence import open_check_store
from tests.integration.agnosticism import bookkeeping
from tests.integration.rls.conftest import BootstrapFactory, ScopedDatabase, application_for
from tests.integration.rls.test_audit_verify import _drift

pytestmark = pytest.mark.integration


async def _problems(
    database: ScopedDatabase, *, audited: bool, recording: tuple[str, ...] = ()
) -> set[str]:
    engine = create_async_engine(database.write, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            store = open_check_store(
                schema=make(SchemaConfig, guard=f"loom_guard_{database.schema}")
            )
            problems = await store.startup_problems(
                connection, ScopedTables(), audited=audited, recording=recording
            )
    finally:
        await engine.dispose()
    return {problem.check for problem in problems}


class TestStartupAudit:
    async def test_an_audited_schema_starts_clean(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("books_start")
        await application_for(
            bookkeeping, database, tmp_path, schema=database.schema
        ).create_tables(database.migrator)

        assert await _problems(database, audited=True) == set()

    async def test_a_marked_table_without_its_trigger_stops_startup(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("books_unmigrated")
        await application_for(
            bookkeeping, database, tmp_path, schema=database.schema
        ).create_tables(database.migrator)

        protected = await _problems(database, audited=True, recording=("accounts", "memos"))
        unmigrated = await _problems(database, audited=True, recording=("memos", "drafts"))

        assert protected == set()
        assert unmigrated == {"audit.trigger"}

    async def test_a_changed_log_column_stops_startup_even_without_marked_tables(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("books_shape")
        await application_for(
            bookkeeping, database, tmp_path, schema=database.schema
        ).create_tables(database.migrator)
        await _drift(database, "ALTER TABLE books_shape.audit_log ADD COLUMN note text")
        try:
            assert "audit.shape" in await _problems(database, audited=False)
        finally:
            await _drift(database, "ALTER TABLE books_shape.audit_log DROP COLUMN note")

    async def test_an_audited_application_on_revision_two_does_not_start(
        self, scoped_database: BootstrapFactory
    ) -> None:
        database = await scoped_database("books_old", revisions=GUARD_REVISIONS.as_of(2))

        assert await _problems(database, audited=True) == {"audit.guard_revision"}
