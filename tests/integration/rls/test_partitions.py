"""Range-partitioned scoped tables: declared on the model, partitioned through the guard.

``notes.NoteEvent`` declares ``__partition_by__ = ("RANGE", "at")``. Every test
installs its own copy of ``notes`` under a fresh schema, creates partitions
with the migrator and reads them as the application users.
"""

from __future__ import annotations

import datetime as dt
import secrets
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.model.redaction import Dsn
from loom.core.schema_names import sql_identifier
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy import scoped_ddl
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls import PartitionRun
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS, GuardRevisions
from loom.stores.sqlalchemy.rls.registry import REGISTERED, GuardRegistry
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.testing import make
from tests.integration.agnosticism import notes
from tests.integration.rls.conftest import (
    SHARED_ROLES,
    BootstrapFactory,
    HandBuilt,
    ScopedDatabase,
    application_for,
)

pytestmark = pytest.mark.integration

U1 = "11111111-1111-1111-1111-111111111111"
U2 = "22222222-2222-2222-2222-222222222222"
JAN = dt.date(2026, 1, 1)
APR = dt.date(2026, 4, 1)
MAY = dt.date(2026, 5, 1)
MONTHS = ("note_events_p202601", "note_events_p202602", "note_events_p202603")


async def _installed(
    scoped_database: BootstrapFactory,
    tmp_path: Path,
    revisions: GuardRevisions = GUARD_REVISIONS,
) -> tuple[str, ScopedDatabase, StoreSchema]:
    schema = f"np{secrets.token_hex(3)}"
    database = await scoped_database(schema, revisions=revisions)
    application = application_for(notes, database, tmp_path, schema=schema)
    await application.create_tables(database.migrator)
    return schema, database, application


@pytest.fixture
async def first_revision_install(
    scoped_database: BootstrapFactory, tmp_path: Path
) -> tuple[str, ScopedDatabase, StoreSchema]:
    """A schema created over a guard that holds only revision 1."""
    return await _installed(scoped_database, tmp_path, GUARD_REVISIONS.as_of(1))


async def _scoped_count(url: str, table: str, owner: str | None) -> int:
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        async with engine.begin() as connection:
            if owner is not None:
                await connection.execute(
                    text("SELECT set_config('loom.scope.owner', :owner, true)"), {"owner": owner}
                )
            return int((await connection.execute(text(f"SELECT count(*) FROM {table}"))).scalar())
    finally:
        await engine.dispose()


async def _sqlstate(url: str, statement: str) -> str:
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        async with engine.begin() as connection:
            await connection.execute(text(statement))
    except DBAPIError as exc:
        return str(getattr(exc.orig, "sqlstate", "") or "")
    finally:
        await engine.dispose()
    return "none"


class TestPartitions:
    async def test_the_compiled_parent_is_range_partitioned_and_protected(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)

        strategy = (
            "SELECT p.partstrat::text || ':' || a.attname FROM pg_partitioned_table p "
            "JOIN pg_attribute a ON a.attrelid = p.partrelid AND a.attnum = p.partattrs[0] "
            f"WHERE p.partrelid = '{schema}.note_events'::regclass"
        )
        assert await database.superuser_user.scalar(strategy) == "r:at"
        registered = (
            f"SELECT count(*) FROM loom_guard_{schema}.scoped_table "
            f"WHERE rel = '{schema}.note_events'::regclass"
        )
        assert await database.superuser_user.scalar(registered) == 1
        report = await application.verify(database.superuser)
        assert report.ok, report.findings

    async def test_partitions_are_created_registered_and_protected_idempotently(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)

        created = await PartitionRun.ensure_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, APR
        )
        again = await PartitionRun.ensure_range_partitions(
            database.migrator, application, "note_events", dt.date(2026, 2, 10), APR
        )

        assert created == MONTHS
        assert again == ()
        inherited = (
            f"SELECT count(*) FROM loom_guard_{schema}.scoped_table t "
            f"JOIN loom_guard_{schema}.scoped_table p ON p.rel = '{schema}.note_events'::regclass "
            "JOIN pg_inherits i ON i.inhrelid = t.rel AND i.inhparent = p.rel "
            "JOIN pg_class c ON c.oid = t.rel "
            "WHERE t.scopes = p.scopes AND t.privileges = p.privileges "
            "AND c.relrowsecurity AND c.relforcerowsecurity"
        )
        assert await database.superuser_user.scalar(inherited) == 3
        bounds = (
            "SELECT pg_get_expr(relpartbound, oid) FROM pg_class "
            f"WHERE oid = '{schema}.{MONTHS[1]}'::regclass"
        )
        assert await database.superuser_user.scalar(bounds) == (
            "FOR VALUES FROM ('2026-02-01 00:00:00+00') TO ('2026-03-01 00:00:00+00')"
        )
        report = await application.verify(database.superuser)
        assert report.ok, report.findings

    async def test_g5_scoped_reads_through_the_parent_and_a_partition_are_filtered(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)
        await PartitionRun.ensure_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, APR
        )
        await database.bypass_user.execute(
            f"INSERT INTO {schema}.note_events (owner_id, at, kind) VALUES "
            f"('{U1}', '2026-01-05', 'a'), ('{U1}', '2026-02-05', 'b'), "
            f"('{U2}', '2026-02-06', 'c')",
        )

        for url in (database.read, database.write):
            assert await _scoped_count(url, f"{schema}.note_events", U1) == 2
            assert await _scoped_count(url, f"{schema}.{MONTHS[1]}", U1) == 1
            assert await _scoped_count(url, f"{schema}.{MONTHS[1]}", U2) == 1
            assert await _scoped_count(url, f"{schema}.note_events", None) == 0
            assert await _scoped_count(url, f"{schema}.{MONTHS[0]}", None) == 0
        insert = (
            f"INSERT INTO {schema}.{MONTHS[0]} (owner_id, at, kind) VALUES "
            f"('{U1}', '2026-01-09', 'x')"
        )
        assert await _sqlstate(database.write, insert) == "42501"

    async def test_the_application_users_cannot_create_or_detach_partitions(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)
        await PartitionRun.ensure_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, APR
        )
        guard = f"loom_guard_{schema}"
        create = (
            f"SELECT {guard}.create_range_partition('{schema}.note_events', 'note_events_p202605', "
            "'2026-05-01', '2026-06-01')"
        )
        detach = f"SELECT {guard}.detach_partition('{schema}.note_events', '{MONTHS[0]}', true)"
        by_hand = (
            f"CREATE TABLE {schema}.note_events_p202605 PARTITION OF {schema}.note_events "
            "FOR VALUES FROM ('2026-05-01') TO ('2026-06-01')"
        )

        for url, user in ((database.read, f"{schema}_ro"), (database.write, f"{schema}_rw")):
            assert await _sqlstate(url, create) == "42501"
            assert await _sqlstate(url, detach) == "42501"
            assert await _sqlstate(url, by_hand) == "42501"
            with pytest.raises(ConfigError) as refused:
                await PartitionRun.ensure_range_partitions(
                    url, application, notes.NoteEvent, APR, MAY
                )
            assert str(refused.value) == (
                f"the migrator must act as '{schema}_owner' inside schema '{schema}', "
                f"found '{user}' in '{schema}': run apply_bootstrap"
            )
        assert await _sqlstate(database.bypass, create) == "42501"

    async def test_misconfigured_event_triggers_stop_the_partitions(
        self, damaged_guard: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = damaged_guard
        guard = f"loom_guard_{database.schema}"

        with pytest.raises(ConfigError) as refused:
            await PartitionRun.ensure_range_partitions(
                database.migrator, application, notes.NoteEvent, JAN, APR
            )

        assert str(refused.value) == (
            f"the guard of schema '{database.schema}' has missing or misconfigured event "
            f"triggers ['{guard}_ddl', '{guard}_drop']: run apply_bootstrap again"
        )

    @pytest.mark.parametrize(
        ("changes", "refusal"),
        [
            ({"roles": SHARED_ROLES}, "database roles must have distinct names"),
            ({"audit_retention_months": 0}, "audit retention_months must be at least 1"),
            ({"scram_iterations": 1}, "scram_iterations must be at least 4096"),
        ],
        ids=["shared-roles", "retention-months", "scram-iterations"],
    )
    async def test_a_hand_built_bootstrap_is_refused_before_the_lock_timeout_is_read(
        self, hand_built: HandBuilt, changes: dict[str, Any], refusal: str
    ) -> None:
        database, store = hand_built(**changes)

        with pytest.raises(ConfigError) as refused:
            await PartitionRun.ensure_range_partitions(
                database.migrator, store, notes.NoteEvent, JAN, APR, lock_timeout="soon"
            )

        assert str(refused.value).startswith(f"{store.path}.schema: {refusal}")

    async def test_partitions_created_in_a_rolled_back_transaction_do_not_exist(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)
        engine = create_async_engine(database.migrator, poolclass=NullPool)
        try:
            async with engine.connect() as connection:
                created = await PartitionRun.ensure_range_partitions(
                    connection, application, notes.NoteEvent, JAN, APR
                )
                assert created == MONTHS
                path = "SELECT current_setting('search_path')"
                assert (
                    await connection.execute(text(path))
                ).scalar() == f"{schema}, loom_guard_{schema}"
                await connection.rollback()
        finally:
            await engine.dispose()

        partitions = (
            f"SELECT count(*) FROM pg_inherits WHERE inhparent = '{schema}.note_events'::regclass"
        )
        assert await database.superuser_user.scalar(partitions) == 0

    async def test_a_python_error_mid_call_restores_the_path_of_the_callers_transaction(
        self, scoped_database: BootstrapFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)

        def failing(value: str) -> str:
            if value == MONTHS[1]:
                raise ValueError(f"{value!r} refused by the test")
            return sql_identifier(value)

        monkeypatch.setattr(scoped_ddl, "sql_identifier", failing)
        engine = create_async_engine(database.migrator, poolclass=NullPool)
        try:
            async with engine.connect() as connection:
                with pytest.raises(ValueError, match="refused by the test"):
                    await PartitionRun.ensure_range_partitions(
                        connection, application, notes.NoteEvent, JAN, APR
                    )
                path = "SELECT current_setting('search_path')"
                assert (
                    await connection.execute(text(path))
                ).scalar() == f"{schema}, loom_guard_{schema}"
                await connection.rollback()
        finally:
            await engine.dispose()

    async def test_retention_detaches_or_drops_partitions_through_the_guard(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)
        await PartitionRun.ensure_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, APR
        )
        await database.bypass_user.execute(
            f"INSERT INTO {schema}.note_events (owner_id, at, kind) VALUES "
            f"('{U1}', '2026-01-05', 'a'), ('{U1}', '2026-02-05', 'b'), "
            f"('{U1}', '2026-03-05', 'c')",
        )

        detached = await PartitionRun.detach_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, dt.date(2026, 2, 1)
        )
        dropped = await PartitionRun.detach_range_partitions(
            database.migrator,
            application,
            notes.NoteEvent,
            dt.date(2026, 2, 1),
            dt.date(2026, 3, 1),
            drop=True,
        )
        repeated = await PartitionRun.detach_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, dt.date(2026, 3, 1), drop=False
        )

        assert (detached, dropped, repeated) == ((MONTHS[0],), (MONTHS[1],), ())
        assert await _scoped_count(database.write, f"{schema}.note_events", U1) == 1
        assert await database.bypass_user.scalar(f"SELECT count(*) FROM {schema}.{MONTHS[0]}") == 1
        assert (
            await database.superuser_user.scalar(f"SELECT to_regclass('{schema}.{MONTHS[1]}')")
            is None
        )
        assert await _sqlstate(database.read, f"SELECT 1 FROM {schema}.{MONTHS[0]}") == "42501"
        registered = f"SELECT count(*) FROM loom_guard_{schema}.scoped_table"
        assert await database.superuser_user.scalar(registered) == 4
        february = dt.date(2026, 2, 1)
        with pytest.raises(DBAPIError, match="dropped by hand"):
            await PartitionRun.detach_range_partitions(
                database.migrator, application, notes.NoteEvent, JAN, february, drop=True
            )
        report = await application.verify(database.superuser)
        assert report.ok, report.findings

    async def test_a_guard_without_partition_support_is_reported_as_pending(
        self, first_revision_install: tuple[str, ScopedDatabase, StoreSchema]
    ) -> None:
        _, database, application = first_revision_install

        with pytest.raises(ConfigError, match="guard revision pending"):
            await PartitionRun.ensure_range_partitions(
                database.migrator, application, notes.NoteEvent, JAN, APR
            )

    async def test_bootstrapping_again_applies_the_missing_revisions(
        self,
        scoped_database: BootstrapFactory,
        first_revision_install: tuple[str, ScopedDatabase, StoreSchema],
    ) -> None:
        schema, _, _ = first_revision_install

        database = await scoped_database(schema)

        revisions = f"SELECT string_agg(n::text, ',' ORDER BY n) FROM loom_guard_{schema}.revision"
        expected = ",".join(str(revision.number) for revision in GUARD_REVISIONS.released)
        assert await database.superuser_user.scalar(revisions) == expected

    async def test_partitions_are_created_once_the_guard_is_upgraded(
        self,
        scoped_database: BootstrapFactory,
        first_revision_install: tuple[str, ScopedDatabase, StoreSchema],
    ) -> None:
        schema, _, application = first_revision_install
        database = await scoped_database(schema)

        created = await PartitionRun.ensure_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, APR
        )

        assert created == MONTHS

    async def test_verify_reports_a_partition_registered_unlike_its_parent(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, application = await _installed(scoped_database, tmp_path)
        await PartitionRun.ensure_range_partitions(
            database.migrator, application, notes.NoteEvent, JAN, APR
        )
        await database.superuser_user.execute(
            f"UPDATE loom_guard_{schema}.scoped_table SET privileges = ARRAY['SELECT', 'INSERT'] "
            f"WHERE rel = '{schema}.{MONTHS[0]}'::regclass",
        )

        report = await application.verify(database.superuser)

        assert {(f.table, f.check) for f in report.findings} == {
            (MONTHS[0], "partition.registration")
        }


@pytest.fixture
async def foreign_parent(
    scoped_database: BootstrapFactory, tmp_path: Path
) -> AsyncIterator[tuple[ScopedDatabase, StoreSchema]]:
    """An installed ``notes`` whose guard registers ``stray`` under a parent outside the schema.

    The parent is named ``note_events``, as the model's partitioned table, but
    lives in another schema, so ``stray`` stands for no model table. The
    registration is removed afterwards: the guard's event triggers assert it
    on every later DDL in the database.
    """
    schema, database, application = await _installed(scoped_database, tmp_path)
    registry = f"loom_guard_{schema}.scoped_table"
    await database.superuser_user.execute(
        f"CREATE SCHEMA {schema}_other AUTHORIZATION {schema}_owner",
        f"SET LOCAL ROLE {schema}_owner",
        f"CREATE TABLE {schema}_other.note_events (at date NOT NULL) PARTITION BY RANGE (at)",
        f"CREATE TABLE {schema}.stray PARTITION OF {schema}_other.note_events "
        "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "RESET ROLE",
        f"INSERT INTO {registry} VALUES ('{schema}.stray'::regclass, '[]'::jsonb, '{{}}')",
    )
    yield database, application
    await database.superuser_user.execute(
        f"DELETE FROM {registry} WHERE rel = '{schema}.stray'::regclass"
    )


class TestForeignParent:
    async def test_verify_reports_the_partition_as_registry_drift(
        self, foreign_parent: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = foreign_parent

        report = await application.verify(database.superuser)

        registry_checks = {"registry", "partition.registration"}
        assert [(f.check, f.actual) for f in report.findings if f.check in registry_checks] == [
            ("registry", "registered tables: ['note_events', 'note_items', 'notes', 'stray']")
        ]

    async def test_the_migrations_guard_refuses_the_partition(
        self, foreign_parent: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = foreign_parent
        guard = SchemaGuard.from_store(application, purpose=GuardPurpose.MIGRATIONS)

        engine = make(StoreEngine, database=application.database.with_url(database.migrator))
        async with engine.connect() as connection:
            with pytest.raises(ConfigError, match=r"missing \[\], unexpected \['stray'\]"):
                await connection.run_sync(guard.require_matching_registry)


class TestGuardRegistryRead:
    async def test_it_runs_only_the_registry_statement(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        schema, database, _ = await _installed(scoped_database, tmp_path)
        guard = {"guard": f"loom_guard_{schema}"}
        statements: list[str] = []

        def record(_conn: object, _cursor: object, statement: str, *_: object) -> None:
            statements.append(statement)

        engine = make(StoreEngine, database=make(DatabaseConfig, url=Dsn(database.superuser)))
        async with engine.connect() as connection:
            await connection.execute(text(scoped_ddl.GUARD_FIRST), guard)
            event.listen(connection.sync_engine, "before_cursor_execute", record)
            await connection.run_sync(GuardRegistry.read, schema=schema)

        assert [statement.replace("$1", ":schema") for statement in statements] == [REGISTERED]
