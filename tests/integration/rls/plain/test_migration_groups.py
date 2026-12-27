"""One store whose tables are migrated by the engine's tree and then the shop's."""

from __future__ import annotations

import asyncio

import pytest
from alembic import command
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from tests.integration.rls.plain.conftest import GroupedStore

pytestmark = pytest.mark.integration

_PRIVILEGES = (
    "SELECT privilege_type FROM information_schema.role_table_grants "
    "WHERE table_schema = :schema AND table_name = :table AND grantee = :grantee ORDER BY 1"
)
_DATA_REVISION = """revision = "d1"
down_revision = None
data_migration = True


def upgrade() -> None:
    from alembic import op

    op.execute("INSERT INTO sources (id, label) VALUES (1, 'feed')")
"""
_ENGINE_DRIFT = (
    "ALTER TABLE {s}.sources DROP COLUMN label",
    "REVOKE SELECT ON {s}.jobs FROM {s}_readers",
)
_SHOP_DRIFT = (
    "ALTER TABLE {s}.offers DROP COLUMN note",
    "REVOKE SELECT ON {s}.offers FROM {s}_readers",
)


class TestMigrationGroups:
    async def test_both_trees_from_empty_leave_a_clean_schema(
        self, migrated_groups: GroupedStore
    ) -> None:
        report = await migrated_groups.application.verify(migrated_groups.database.superuser)

        assert report.findings == ()
        await migrated_groups.generated("shop").check()

    @pytest.mark.parametrize(
        ("group", "drift"),
        [("shop", _ENGINE_DRIFT), ("engine", _SHOP_DRIFT)],
        ids=["shop-leaves-engine", "engine-leaves-shop"],
    )
    async def test_autogenerate_proposes_nothing_of_the_other_group(
        self, migrated_groups: GroupedStore, group: str, drift: tuple[str, ...]
    ) -> None:
        await migrated_groups.break_by_hand(*drift)

        generated = await migrated_groups.generated(group).generate_next()

        assert generated.operations("upgrade") == ["pass"]

    @pytest.mark.parametrize(
        ("running", "pending", "drift"),
        [("engine", "shop", _SHOP_DRIFT), ("shop", "engine", _ENGINE_DRIFT)],
        ids=["engine-over-pending-shop", "shop-over-pending-engine"],
    )
    async def test_a_group_behind_its_head_is_not_judged(
        self,
        migrated_groups: GroupedStore,
        running: str,
        pending: str,
        drift: tuple[str, ...],
    ) -> None:
        migrated_groups.groups[pending].add_revision("p1")
        await migrated_groups.break_by_hand(*drift)
        migrated_groups.groups[running].add_revision("r1")

        await migrated_groups.upgrades(running)

        await migrated_groups.generated(running).check()

    @pytest.mark.parametrize(
        ("running", "target", "table"),
        [("shop", "head", "jobs"), ("shop", "r1", "jobs"), ("engine", "head", "offers")],
        ids=["shop-at-head", "shop-before-head", "engine-at-head"],
    )
    async def test_a_weakened_table_of_a_group_at_head_is_refused(
        self, migrated_groups: GroupedStore, running: str, target: str, table: str
    ) -> None:
        migrated_groups.groups[running].add_revision("r1")
        migrated_groups.groups[running].add_revision("r2")
        await migrated_groups.break_by_hand(f"REVOKE SELECT ON {{s}}.{table} FROM {{s}}_readers")
        upgrade = migrated_groups.upgrades(running, target)

        with pytest.raises(ConfigError, match=f"table {table}, check"):
            await upgrade

    async def test_a_failing_shop_keeps_the_engine_and_a_repeat_finishes(
        self, grouped: GroupedStore
    ) -> None:
        await grouped.migrates("engine")
        shop = grouped.groups["shop"]
        await grouped.generated("shop").generate_next()
        shop.add_revision("s2", "SELECT 1 / 0")
        failing = grouped.upgrades("shop")
        with pytest.raises(DBAPIError, match="division by zero"):
            await failing
        database = grouped.database
        granted = await database.superuser_user.scalars(
            _PRIVILEGES,
            schema=database.schema,
            table="sources",
            grantee=f"{database.schema}_readers",
        )
        (shop.trees.structural / "versions" / "s2.py").unlink()

        await grouped.upgrades("shop")

        report = await grouped.application.verify(database.superuser)
        assert (granted, report.findings) == (("SELECT",), ())

    async def test_data_migrations_wait_for_every_group(self, grouped: GroupedStore) -> None:
        await grouped.migrates("engine")
        await grouped.generated("shop").generate_next()
        trees = grouped.groups["shop"].trees
        trees.write_revision(trees.data, "d1", _DATA_REVISION)
        config = trees.config(trees.data, grouped.database.write_all)
        refused = asyncio.to_thread(command.upgrade, config, "head")
        with pytest.raises(ConfigError, match="^migration group shop must be at head"):
            await refused
        await grouped.upgrades("shop")

        await asyncio.to_thread(command.upgrade, config, "head")

        assert await grouped.database.read_all_user.scalar("SELECT label FROM sources") == "feed"

    async def test_the_all_rows_writer_only_reads_each_version_table(
        self, grouped: GroupedStore
    ) -> None:
        await grouped.migrates("engine")
        database = grouped.database
        writer = f"{database.schema}_setup"

        held = [
            await database.superuser_user.scalars(
                _PRIVILEGES,
                schema=database.schema,
                table=f"alembic_version_{group}",
                grantee=writer,
            )
            for group in ("engine", "shop")
        ]

        assert held == [("SELECT",), ("SELECT",)]
