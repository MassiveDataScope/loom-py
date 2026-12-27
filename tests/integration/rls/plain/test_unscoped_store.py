"""A store with ``schema.roles``, no guard and no scoped or audited table is migrated."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from alembic import command
from sqlalchemy import create_engine, inspect
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import StoreSchema
from tests.integration.rls.conftest import MigratedSchema

pytestmark = pytest.mark.integration

_SEED = (
    "INSERT INTO shelves (name) VALUES ('fiction')",
    "INSERT INTO volumes (id, shelf_id, title) VALUES (1, 1, 'Emma')",
)
_TITLES = "SELECT s.name || ':' || v.title FROM volumes v JOIN shelves s ON s.id = v.shelf_id"
_LEDGERS = "SELECT count(*) FROM ledgers"
_GRANTS = (
    "SELECT grantee || ' ' || privilege_type || ' ' || table_name "
    "FROM information_schema.role_table_grants WHERE table_schema = :schema ORDER BY 1"
)
_DATA_REVISION = """revision = "d1"
down_revision = None
data_migration = True


def upgrade() -> None:
    from alembic import op

    op.execute("INSERT INTO shelves (name) VALUES ('poetry')")
"""


class TestUnscopedStore:
    async def test_the_write_user_writes_and_the_read_user_only_reads(
        self, library: MigratedSchema
    ) -> None:
        database = library.reviewed.database

        await database.write_user.execute(*_SEED)

        assert await database.read_user.scalars(_TITLES) == ("fiction:Emma",)
        with pytest.raises(DBAPIError, match="permission denied"):
            await database.read_user.execute("DELETE FROM volumes")

    async def test_only_read_all_reaches_a_table_that_declares_no_access(
        self, library: MigratedSchema
    ) -> None:
        database = library.reviewed.database

        for user in (database.read_user, database.write_user):
            with pytest.raises(DBAPIError, match="permission denied"):
                await user.scalar(_LEDGERS)
        assert await database.read_all_user.scalar(_LEDGERS) == 0

    async def test_a_second_upgrade_changes_no_grant(self, library: MigratedSchema) -> None:
        database = library.reviewed.database
        superuser = database.superuser_user
        granted = await superuser.scalars(_GRANTS, schema=database.schema)

        await asyncio.to_thread(command.upgrade, library.config, "head")

        assert await superuser.scalars(_GRANTS, schema=database.schema) == granted

    async def test_a_grant_added_by_hand_is_refused_by_the_next_upgrade(
        self, library: MigratedSchema
    ) -> None:
        database = library.reviewed.database
        s = database.schema
        await database.superuser_user.execute(f"GRANT SELECT ON {s}.ledgers TO {s}_readers")
        config = library.config

        with pytest.raises(ConfigError, match="table ledgers, check"):
            await asyncio.to_thread(command.upgrade, config, "head")

    @pytest.mark.parametrize(
        ("tampered", "finding"),
        [
            ("DROP TABLE {s}.volumes", ("volumes", "table.missing")),
            ("DROP TABLE {s}.ledgers", ("ledgers", "table.missing")),
            (
                "REVOKE USAGE ON SEQUENCE {s}.shelves_id_seq FROM {s}_writers",
                ("shelves", "sequence.usage"),
            ),
        ],
        ids=["missing-granted-table", "missing-closed-table", "unusable-sequence"],
    )
    async def test_verify_reports_what_the_schema_owner_did_not_leave(
        self, library: MigratedSchema, tampered: str, finding: tuple[str, str]
    ) -> None:
        database = library.reviewed.database
        await database.superuser_user.execute(tampered.format(s=database.schema))

        report = await library.reviewed.application.verify(database.superuser)

        assert [(found.table, found.check) for found in report.findings] == [finding]

    async def test_a_data_migration_runs_as_the_write_all_user(
        self, library: MigratedSchema
    ) -> None:
        database = library.reviewed.database
        trees = library.trees
        trees.write_revision(trees.data, "d1", _DATA_REVISION)

        await asyncio.to_thread(
            command.upgrade, trees.config(trees.data, database.write_all), "head"
        )

        assert await database.read_user.scalars("SELECT name FROM shelves") == ("poetry",)

    async def test_create_tables_on_sqlite_only_creates_them(
        self, unprovisioned_library: StoreSchema, tmp_path: Path
    ) -> None:
        path = tmp_path / "library.db"

        await unprovisioned_library.create_tables(f"sqlite+aiosqlite:///{path}")

        tables = inspect(create_engine(f"sqlite:///{path}")).get_table_names()
        assert tables == ["ledgers", "shelves", "volumes"]
