"""Alembic runners against a real Postgres (T019, FR-025 to FR-028, A5, H2).

The structural tree runs as the migrator acting as owner; the data tree runs
as a declared bypass user. Both trees share one advisory lock per schema and
every revision closes with the guard's assertion.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import msgspec
import pytest
import yaml
from alembic import command
from alembic.config import CommandLine
from sqlalchemy import Connection, Engine, event, text
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.core.environment_variables import CONFIG_DIR_VARIABLE
from loom.core.model.redaction import RedactedMap
from loom.stores.sqlalchemy.alembic import AlembicAttribute
from loom.stores.sqlalchemy.migrations import alembic_config, check
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from tests.integration.agnosticism import bookkeeping, notes, sites
from tests.integration.rls.conftest import (
    BootstrapFactory,
    ScopedDatabase,
    Trees,
    application_for,
    execute,
    scalar,
    upgraded_trees,
)

pytestmark = pytest.mark.integration

_DATA_REVISION = '''"""Review every note, whatever its boundary."""

from alembic import op

revision = "d0001"
down_revision = None
data_migration = True


def upgrade() -> None:
    op.execute("UPDATE {schema}.notes SET body = current_user")


def downgrade() -> None:
    op.execute("UPDATE {schema}.notes SET body = ''")
'''

_MIGRATION_APPLICATION_NAME = "loom-migrations"

_RECORD_APPLICATION_NAME_REVISION = '''"""Write the session's application name into every note."""

from alembic import op

revision = "d0002"
down_revision = None
data_migration = True


def upgrade() -> None:
    op.execute("UPDATE {schema}.notes SET body = current_setting('application_name')")


def downgrade() -> None:
    pass
'''

_MISPLACED_DATA_REVISION = '''"""A data revision dropped into the structural tree by mistake."""

revision = "s9999"
down_revision = None
data_migration = True


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
'''

_STRUCTURAL_IN_DATA_TREE = '''"""A revision without the data marker inside the data tree."""

revision = "d9999"
down_revision = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
'''


_LABELS = (
    ("SELECT current_user, current_schema()", "landing"),
    ("'functions' AS kind", "revision"),
    ("pg_event_trigger", "event_triggers"),
    ("pg_advisory_unlock", "unlock"),
    ("pg_advisory_lock", "lock"),
    ("statement_timeout", "timeouts"),
    ("set_config('lock_timeout'", "lock_timeout"),
    ("pg_catalog, pg_temp", "guard_first"),
    ("prepare_version_tables", "prepare"),
    ("assert_scoped_schema", "assert"),
)


@pytest.fixture
def loom_statements() -> Iterator[list[str]]:
    """Every statement, commit and rollback any engine runs meanwhile; unlabelled ones as other."""
    log: list[str] = []

    def executed(_conn: Connection, _cursor: Any, statement: str, *_args: Any) -> None:
        log.append(next((label for fragment, label in _LABELS if fragment in statement), "other"))

    listeners = {
        "before_cursor_execute": executed,
        "commit": lambda _conn: log.append("commit"),
        "rollback": lambda _conn: log.append("rollback"),
    }
    for name, listener in listeners.items():
        event.listen(Engine, name, listener)
    yield log
    for name, listener in listeners.items():
        event.remove(Engine, name, listener)


async def _upgrade_in_subprocess(location: Path, url: str, config_path: Path) -> None:
    """Alembic's environment proxy is process-global: concurrent runners are processes."""
    code = (
        "from alembic import command\n"
        "from loom.stores.sqlalchemy.migrations import alembic_config\n"
        f"command.upgrade(alembic_config({str(location)!r}, {url!r}), 'head')\n"
    )
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        code,
        cwd=Path(__file__).parents[3],
        env={**os.environ, CONFIG_DIR_VARIABLE: str(config_path)},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _out, err = await process.communicate()
    assert process.returncode == 0, err.decode()


_FAILING_REVISION = '''"""A first revision that fails after Alembic created its version table."""

from alembic import op

revision = "f0001"
down_revision = None


def upgrade() -> None:
    op.execute("SELECT 1/0")


def downgrade() -> None:
    pass
'''

_PARTITIONS_REVISION = '''"""Partitions of note_events for the first quarter of 2026."""

from alembic import op
import loom.stores.sqlalchemy.migrations.operations

revision = "p0002"
down_revision = {down!r}


def upgrade() -> None:
    op.ensure_range_partitions("note_events", "2026-01-01", "2026-04-01", interval="month")


def downgrade() -> None:
    op.detach_range_partitions(
        "note_events", "2026-01-01", "2026-04-01", interval="month", drop=True
    )
'''


def _application_name_overlay(name: str) -> dict[str, Any]:
    settings = {"server_settings": {"application_name": name}}
    return {"stores": {"default": {"connect_args": settings}}}


class TestMigrations:
    async def test_autogenerated_revision_upgrades_and_protects_every_scoped_table(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_auto")

        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_auto")

        source = trees.revision().read_text()
        assert "op.open_hatch()" in source
        assert source.count("op.protect_scoped_table(") == 3
        assert "op.execute" not in source
        assert "loom_guard" not in source

        registered = "SELECT count(*) FROM loom_guard_notes_auto.scoped_table"
        assert await scalar(database.superuser, registered) == 3
        version_tables = (
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'notes_auto' "
            "AND tablename IN ('alembic_version', 'alembic_version_data')"
        )
        tables = "SELECT string_agg(tablename, ',') FROM pg_tables WHERE schemaname = 'notes_auto'"
        assert await scalar(database.superuser, version_tables) == 2, await scalar(
            database.superuser, tables
        )
        bypass_privileges = (
            "SELECT string_agg(a.privilege_type, ',' ORDER BY a.privilege_type) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, "
            "LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee "
            "WHERE n.nspname = 'notes_auto' AND c.relname = 'alembic_version' "
            "AND r.rolname = 'notes_auto_ops'"
        )
        assert await scalar(database.superuser, bypass_privileges) == "SELECT"
        assert await scalar(database.read, "SELECT count(*) FROM notes_auto.notes") == 0

    async def test_two_concurrent_upgrades_serialize_and_the_second_does_nothing(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_twice")
        application = application_for(notes, database, tmp_path, schema="notes_twice")
        trees = Trees(tmp_path, application)
        first = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, first, "initial", autogenerate=True)
        config_path = tmp_path / "notes_twice_config"
        config_path.mkdir()
        (config_path / "base.yaml").write_bytes((tmp_path / "notes_twice.yaml").read_bytes())

        await asyncio.gather(
            _upgrade_in_subprocess(trees.structural, database.migrator, config_path),
            _upgrade_in_subprocess(trees.structural, database.migrator, config_path),
        )

        registered = "SELECT count(*) FROM loom_guard_notes_twice.scoped_table"
        assert await scalar(database.superuser, registered) == 3
        versions = "SELECT count(*) FROM notes_twice.alembic_version"
        assert await scalar(database.superuser, versions) == 1

    async def test_upgrading_one_schema_does_not_block_another(
        self, scoped_database: BootstrapFactory, tmp_path: Path, admin_connection: Any
    ) -> None:
        await scoped_database("notes_locked")
        sites_database = await scoped_database(sites.SCHEMA)
        await admin_connection.execute(
            text("SELECT pg_advisory_lock(hashtextextended('loom.schema:notes_locked', 0))")
        )

        trees = await asyncio.wait_for(upgraded_trees(sites_database, sites, tmp_path), timeout=60)

        registered = "SELECT count(*) FROM loom_guard_sites.scoped_table"
        assert await scalar(sites_database.superuser, registered) == len(trees.application.scoped)

    async def test_a_data_revision_in_the_structural_tree_is_rejected(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_misplaced")
        application = application_for(notes, database, tmp_path, schema="notes_misplaced")
        trees = Trees(tmp_path, application)
        trees.write_revision(
            trees.structural,
            "s9999_misplaced",
            _MISPLACED_DATA_REVISION.format(schema="notes_misplaced"),
        )
        config = trees.config(trees.structural, database.migrator)

        with pytest.raises(ConfigError, match="data_migration"):
            await asyncio.to_thread(command.upgrade, config, "head")

    async def test_the_data_runner_requires_a_declared_bypass_user(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_bypass")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_bypass")
        trees.write_revision(
            trees.data, "d0001_review", _DATA_REVISION.format(schema="notes_bypass")
        )
        as_migrator = trees.config(trees.data, database.migrator)

        with pytest.raises(ConfigError, match="bypass"):
            await asyncio.to_thread(command.upgrade, as_migrator, "head")

    async def test_the_data_runner_requires_the_structural_tree_at_head(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_head")
        application = application_for(notes, database, tmp_path, schema="notes_head")
        trees = Trees(tmp_path, application)
        structural = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, structural, "initial", autogenerate=True)
        trees.write_revision(trees.data, "d0001_review", _DATA_REVISION.format(schema="notes_head"))
        data = trees.config(trees.data, database.bypass)

        with pytest.raises(ConfigError, match="structural"):
            await asyncio.to_thread(command.upgrade, data, "head")

    async def test_a_data_revision_updates_every_boundary_without_switching_role(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_data")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_data")
        await execute(
            database.bypass,
            "INSERT INTO notes_data.notes (owner_id, editor, body) "
            "VALUES ('u1', 'e', 'a'), ('u2', 'e', 'b')",
        )
        trees.write_revision(trees.data, "d0001_review", _DATA_REVISION.format(schema="notes_data"))
        config = trees.config(trees.data, database.bypass)

        await asyncio.to_thread(command.upgrade, config, "head")

        reviewed = "SELECT count(*) FROM notes_data.notes WHERE body = 'notes_data_ops'"
        assert await scalar(database.bypass, reviewed) == 2
        versions = "SELECT version_num FROM notes_data.alembic_version_data"
        assert await scalar(database.superuser, versions) == "d0001"

    async def test_the_stores_connect_args_reach_the_migration_engine(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_options")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_options")
        server_settings = {"server_settings": {"application_name": _MIGRATION_APPLICATION_NAME}}
        trees.application = replace(
            trees.application,
            database=msgspec.structs.replace(
                trees.application.database, connect_args=RedactedMap(server_settings)
            ),
        )
        await execute(
            database.bypass,
            "INSERT INTO notes_options.notes (owner_id, editor, body) VALUES ('u1', 'e', 'a')",
        )
        trees.write_revision(
            trees.data,
            "d0002_application_name",
            _RECORD_APPLICATION_NAME_REVISION.format(schema="notes_options"),
        )

        await asyncio.to_thread(command.upgrade, trees.config(trees.data, database.bypass), "head")

        recorded = "SELECT string_agg(body, ',') FROM notes_options.notes"
        assert await scalar(database.bypass, recorded) == _MIGRATION_APPLICATION_NAME

    async def test_a_structural_revision_in_the_data_tree_is_rejected(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_struct")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_struct")
        trees.write_revision(trees.data, "d9999_structural", _STRUCTURAL_IN_DATA_TREE)
        config = trees.config(trees.data, database.bypass)

        with pytest.raises(ConfigError, match="data_migration"):
            await asyncio.to_thread(command.upgrade, config, "head")

    async def test_check_passes_at_head_and_reports_column_and_registry_drift(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_check")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_check")
        config = trees.config(trees.structural, database.migrator)

        await asyncio.to_thread(check, config, trees.application)

        await execute(database.superuser, "ALTER TABLE notes_check.notes DROP COLUMN body")
        with pytest.raises(ConfigError, match="body"):
            await asyncio.to_thread(check, config, trees.application)

        await execute(
            database.superuser,
            "ALTER TABLE notes_check.notes ADD COLUMN body text NOT NULL DEFAULT ''",
            "ALTER TABLE notes_check.notes ALTER COLUMN body DROP DEFAULT",
        )
        await execute(
            database.superuser,
            "DELETE FROM loom_guard_notes_check.scoped_table "
            "WHERE rel = 'notes_check.note_events'::regclass",
        )
        with pytest.raises(ConfigError, match="registry.*note_events"):
            await asyncio.to_thread(check, config, trees.application)

        await execute(
            database.superuser,
            "DROP EVENT TRIGGER loom_guard_notes_check_ddl",
            "DROP EVENT TRIGGER loom_guard_notes_check_drop",
        )

    async def test_verify_is_clean_after_an_upgrade(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        from loom.stores.sqlalchemy.rls import verify

        database = await scoped_database("notes_verified")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_verified")

        report = await verify(database.superuser, trees.application)

        assert report.ok, report.findings

    async def test_a_failed_first_revision_leaves_the_bypass_read_only_on_the_version_table(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_failed")
        application = application_for(notes, database, tmp_path, schema="notes_failed")
        trees = Trees(tmp_path, application)
        trees.write_revision(trees.structural, "f0001_fails", _FAILING_REVISION)
        config = trees.config(trees.structural, database.migrator)

        with pytest.raises(Exception, match="division by zero"):
            await asyncio.to_thread(command.upgrade, config, "head")

        privileges = (
            "SELECT string_agg(a.privilege_type, ',' ORDER BY a.privilege_type) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, "
            "LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee "
            "WHERE n.nspname = 'notes_failed' AND c.relname = 'alembic_version' "
            "AND r.rolname = 'notes_failed_ops'"
        )
        assert await scalar(database.superuser, privileges) == "SELECT"

    async def test_check_does_not_write_to_the_database(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_readonly")
        application = application_for(notes, database, tmp_path, schema="notes_readonly")
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)

        with pytest.raises(ConfigError):
            await asyncio.to_thread(check, config, application)

        tables = "SELECT count(*) FROM pg_tables WHERE schemaname = 'notes_readonly'"
        assert await scalar(database.superuser, tables) == 0

    async def test_a_structural_run_keeps_its_statement_order(
        self, scoped_database: BootstrapFactory, tmp_path: Path, loom_statements: list[str]
    ) -> None:
        database = await scoped_database("notes_order")
        application = application_for(notes, database, tmp_path, schema="notes_order")
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "noop")
        loom_statements.clear()

        await asyncio.to_thread(command.upgrade, config, "head")

        assert loom_statements == [
            *("landing", "revision", "event_triggers", "lock_timeout", "lock", "guard_first"),
            *("prepare", "commit"),
            *("timeouts", "other", "other", "other", "other", "guard_first", "assert", "commit"),
            *("timeouts", "guard_first", "other", "other", "other", "assert", "commit"),
            *("timeouts", "unlock", "commit"),
        ]

    async def test_an_audited_revision_puts_the_guard_first_once_before_its_assertion(
        self, scoped_database: BootstrapFactory, tmp_path: Path, loom_statements: list[str]
    ) -> None:
        database = await scoped_database("books_order")
        application = application_for(bookkeeping, database, tmp_path, schema="books_order")
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "noop")
        loom_statements.clear()

        await asyncio.to_thread(command.upgrade, config, "head")

        revision = " ".join(loom_statements).split("commit")[1].split()
        assert revision.count("guard_first") == 1

    async def test_a_data_run_keeps_its_statement_order_without_structure_guard_calls(
        self, scoped_database: BootstrapFactory, tmp_path: Path, loom_statements: list[str]
    ) -> None:
        database = await scoped_database("notes_data_order")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_data_order")
        trees.write_revision(
            trees.data, "d0001_review", _DATA_REVISION.format(schema="notes_data_order")
        )
        config = trees.config(trees.data, database.bypass)
        loom_statements.clear()

        await asyncio.to_thread(command.upgrade, config, "head")

        assert loom_statements == [
            *("other", "lock_timeout", "lock", "other", "other", "commit"),
            *("timeouts", "other", "other", "other", "other", "other", "commit"),
            *("timeouts", "unlock", "commit"),
        ]

    async def test_a_read_only_data_run_takes_no_lock(
        self, scoped_database: BootstrapFactory, tmp_path: Path, loom_statements: list[str]
    ) -> None:
        database = await scoped_database("notes_data_read_only")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_data_read_only")
        config = trees.config(trees.data, database.bypass)
        config.attributes[AlembicAttribute.READ_ONLY] = True
        loom_statements.clear()

        await asyncio.to_thread(command.upgrade, config, "head")

        assert "lock" not in loom_statements

    async def test_check_runs_on_the_callers_schema_over_a_recorded_one(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_check_caller")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_check_caller")
        config = trees.config(trees.structural, database.migrator)
        config.attributes[AlembicAttribute.STORE_SCHEMA] = "a stale schema"

        await asyncio.to_thread(check, config, trees.application)

        assert config.attributes[AlembicAttribute.STORE_SCHEMA] is trees.application

    async def test_repeated_config_arguments_merge_in_order_through_the_shipped_env(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_x_config")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_x_config")
        await execute(
            database.bypass,
            "INSERT INTO notes_x_config.notes (owner_id, editor, body) VALUES ('u1', 'e', 'a')",
        )
        trees.write_revision(
            trees.data,
            "d0002_application_name",
            _RECORD_APPLICATION_NAME_REVISION.format(schema="notes_x_config"),
        )
        first, second = tmp_path / "first.yaml", tmp_path / "second.yaml"
        first.write_text(yaml.safe_dump(_application_name_overlay("first")))
        second.write_text(yaml.safe_dump(_application_name_overlay("second")))
        order = (tmp_path / "notes_x_config.yaml", first, second, first)
        arguments = [part for path in order for part in ("-x", f"config={path}")]
        config = alembic_config(str(trees.data), database.bypass)
        config.cmd_opts = CommandLine().parser.parse_args(arguments)

        await asyncio.to_thread(command.upgrade, config, "head")

        recorded = "SELECT string_agg(body, ',') FROM notes_x_config.notes"
        assert await scalar(database.bypass, recorded) == "first"

    async def test_a_shadowing_assertion_in_the_application_schema_never_closes_a_revision(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_shadow")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_shadow")
        await execute(
            database.superuser,
            "ALTER EVENT TRIGGER loom_guard_notes_shadow_ddl DISABLE",
            "SET ROLE notes_shadow_owner",
            "CREATE FUNCTION notes_shadow.assert_scoped_schema() RETURNS void "
            "LANGUAGE sql AS $$ SELECT $$",
            "RESET ROLE",
            "ALTER EVENT TRIGGER loom_guard_notes_shadow_ddl ENABLE ALWAYS",
        )
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "noop")

        try:
            with pytest.raises(DBAPIError, match="collide"):
                await asyncio.to_thread(command.upgrade, config, "head")
        finally:
            await execute(
                database.superuser,
                "DROP EVENT TRIGGER loom_guard_notes_shadow_ddl",
                "DROP EVENT TRIGGER loom_guard_notes_shadow_drop",
            )

    async def test_a_guard_below_the_minimum_revision_stops_the_runner(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("books_pending", revisions=GUARD_REVISIONS.as_of(2))
        application = application_for(bookkeeping, database, tmp_path, schema="books_pending")
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "noop")

        with pytest.raises(ConfigError, match="guard revision pending"):
            await asyncio.to_thread(command.upgrade, config, "head")

    async def test_a_misconfigured_guard_event_trigger_stops_the_runner(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_untriggered")
        application = application_for(notes, database, tmp_path, schema="notes_untriggered")
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "noop")
        await execute(
            database.superuser, "ALTER EVENT TRIGGER loom_guard_notes_untriggered_drop DISABLE"
        )
        refused = r"missing or misconfigured event triggers \['loom_guard_notes_untriggered_drop'\]"

        with pytest.raises(ConfigError, match=refused):
            await asyncio.to_thread(command.upgrade, config, "head")

    async def test_a_partitioned_table_takes_partitions_from_a_revision_and_checks_clean(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        from loom.stores.sqlalchemy.rls import verify

        database = await scoped_database("notes_parts")
        trees = await upgraded_trees(database, notes, tmp_path, schema="notes_parts")
        initial = trees.revision()
        source = initial.read_text()
        assert "postgresql_partition_by='RANGE (at)'" in source
        assert "op.drop_partitions('note_events')" in source
        down = initial.stem.split("_", 1)[0]
        trees.write_revision(
            trees.structural, "p0002_partitions", _PARTITIONS_REVISION.format(down=down)
        )
        config = trees.config(trees.structural, database.migrator)

        await asyncio.to_thread(command.upgrade, config, "head")

        partitions = (
            "SELECT string_agg(c.relname, ',' ORDER BY c.relname) FROM pg_inherits i "
            "JOIN pg_class c ON c.oid = i.inhrelid "
            "JOIN loom_guard_notes_parts.scoped_table t ON t.rel = c.oid "
            "WHERE i.inhparent = 'notes_parts.note_events'::regclass"
        )
        assert await scalar(database.superuser, partitions) == (
            "note_events_p202601,note_events_p202602,note_events_p202603"
        )
        await asyncio.to_thread(check, config, trees.application)
        report = await verify(database.superuser, trees.application)
        assert report.ok, report.findings

        await asyncio.to_thread(command.downgrade, config, down)
        assert await scalar(database.superuser, partitions) is None
        await asyncio.to_thread(command.upgrade, config, "head")
        await asyncio.to_thread(command.downgrade, config, "base")

        tables = (
            "SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_tables "
            "WHERE schemaname = 'notes_parts'"
        )
        assert await scalar(database.superuser, tables) == "alembic_version,alembic_version_data"
        registered = "SELECT count(*) FROM loom_guard_notes_parts.scoped_table"
        assert await scalar(database.superuser, registered) == 0

    async def test_a_revision_audits_the_tables_it_creates_before_it_commits(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        """A later revision failing, so the run never reconciles, leaves no audited table bare."""
        database = await scoped_database("books_revision")
        application = application_for(bookkeeping, database, tmp_path, schema="books_revision")
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        initial = await asyncio.to_thread(command.revision, config, "initial", autogenerate=True)
        failing = _FAILING_REVISION.replace(
            "down_revision = None", f"down_revision = {initial.revision!r}"
        )
        trees.write_revision(trees.structural, "f0001_fails", failing)

        with pytest.raises(DBAPIError, match="division by zero"):
            await asyncio.to_thread(command.upgrade, config, "head")

        audited = (
            "SELECT string_agg(c.relname, ',' ORDER BY c.relname) "
            "FROM loom_guard_books_revision.audited_table a JOIN pg_class c ON c.oid = a.rel"
        )
        assert await scalar(database.superuser, audited) == "accounts,memos"
        triggers = (
            "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'books_revision' AND t.tgname = 'loom_audit_record'"
        )
        assert await scalar(database.superuser, triggers) == 2


class TestRostersUpgrade:
    async def test_the_upgrade_registers_both_tables_with_the_guard(
        self, rosters_upgraded: tuple[ScopedDatabase, Trees]
    ) -> None:
        database, _ = rosters_upgraded
        registered = "SELECT count(*) FROM loom_guard_rosters_auto.scoped_table"

        assert await scalar(database.superuser, registered) == 2

    async def test_the_upgrade_creates_the_constraints_under_their_convention_names(
        self, rosters_upgraded: tuple[ScopedDatabase, Trees]
    ) -> None:
        database, _ = rosters_upgraded
        constraints = (
            "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint "
            "WHERE conrelid IN ('rosters_auto.rosters'::regclass, 'rosters_auto.seats'::regclass)"
        )

        assert await scalar(database.superuser, constraints) == (
            "ck_seats_status_code,fk_seats_tenant_id_roster_id,pk_rosters,pk_seats,uq_rosters_tenant_id_code"
        )

    async def test_the_upgrade_creates_the_partial_indexes(
        self, rosters_upgraded: tuple[ScopedDatabase, Trees]
    ) -> None:
        database, _ = rosters_upgraded
        partials = (
            "SELECT string_agg(concat_ws(' ', indexrelid::regclass, indisunique, "
            "pg_get_expr(indpred, indrelid)), ',' ORDER BY indexrelid::regclass::text) "
            "FROM pg_index WHERE indrelid = 'rosters_auto.seats'::regclass AND indpred IS NOT NULL"
        )

        assert await scalar(database.superuser, partials) == (
            "rosters_auto.ix_seats_active f (status_code = 'active'::text),"
            "rosters_auto.uq_seats_owner t is_owner"
        )

    async def test_check_is_clean_after_the_upgrade(
        self, rosters_upgraded: tuple[ScopedDatabase, Trees]
    ) -> None:
        database, trees = rosters_upgraded
        config = trees.config(trees.structural, database.migrator)

        await asyncio.to_thread(check, config, trees.application)
