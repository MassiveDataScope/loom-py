"""One store whose tables are migrated by the engine's tree and then the shop's."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.rls import PartitionRun
from tests.integration.rls.apps.crawl_shop.watches import Watch
from tests.integration.rls.plain.conftest import (
    ENGINE,
    JANUARY,
    MARCH,
    PINS,
    SCOPED_ENGINE,
    SHARED_ENGINE,
    SHOP,
    DeclareGroups,
    GroupedStore,
)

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
_OFFERS = f"{SHOP}.offers"
_DROP_WATCHES = ("DROP TABLE {s}.watches",)
_DROP_SHOP = ("DROP TABLE {s}.watches", "DROP TABLE {s}.offers")
_UNPROTECTED_WATCHES = (
    *(
        f"DROP POLICY loom_{command_name} ON {{s}}.watches"
        for command_name in ("select", "insert", "update", "delete")
    ),
    "ALTER TABLE {s}.watches NO FORCE ROW LEVEL SECURITY",
    "ALTER TABLE {s}.watches DISABLE ROW LEVEL SECURITY",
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

    async def test_a_single_group_migrates_from_empty(self, declare_groups: DeclareGroups) -> None:
        store = await declare_groups(engine=ENGINE)

        await store.migrates("engine")

        assert (await store.application.verify(store.database.superuser)).findings == ()

    @pytest.mark.parametrize(
        ("move", "target"),
        [(command.upgrade, "head"), (command.downgrade, "base"), (command.stamp, "base")],
        ids=["upgrade", "downgrade", "stamp"],
    )
    async def test_a_later_group_is_refused_while_an_earlier_one_is_behind(
        self, migrated_groups: GroupedStore, move: Callable[[Config, str], None], target: str
    ) -> None:
        migrated_groups.groups["engine"].add_revision("p1")
        migrated_groups.groups["shop"].add_revision("s1")
        applied = await migrated_groups.history("shop")
        refused = asyncio.to_thread(move, migrated_groups.groups["shop"].config, target)

        with pytest.raises(
            ConfigError, match="^migration group engine must be at head before migration group shop"
        ):
            await refused

        assert await migrated_groups.history("shop") == applied

    async def test_a_later_group_is_compared_while_an_earlier_one_is_behind(
        self, migrated_groups: GroupedStore
    ) -> None:
        migrated_groups.groups["engine"].add_revision("p1")
        await migrated_groups.break_by_hand(*_ENGINE_DRIFT)
        await migrated_groups.generated("shop").check()

        generated = await migrated_groups.generated("shop").generate_next()

        assert generated.operations("upgrade") == ["pass"]

    async def test_an_earlier_group_skips_the_tables_of_one_behind(
        self, migrated_groups: GroupedStore
    ) -> None:
        migrated_groups.groups["shop"].add_revision("p1")
        await migrated_groups.break_by_hand(*_SHOP_DRIFT)
        migrated_groups.groups["engine"].add_revision("r1")

        await migrated_groups.upgrades("engine")

        await migrated_groups.generated("engine").check()

    @pytest.mark.parametrize(
        ("packages", "drops"),
        [((ENGINE, _OFFERS), _DROP_WATCHES), ((ENGINE,), _DROP_SHOP)],
        ids=["one-table-retired", "a-group-left-without-models"],
    )
    async def test_a_retired_table_is_not_judged_until_its_group_drops_it(
        self,
        migrated_groups: GroupedStore,
        packages: tuple[str, ...],
        drops: tuple[str, ...],
    ) -> None:
        retired = migrated_groups.reading(*packages)
        retired.groups["shop"].add_scripted_revision(
            "r1", "\n".join(f"op.execute({statement!r})" for statement in drops)
        )
        retired.groups["engine"].add_revision("r2")

        await retired.upgrades("engine")
        await retired.upgrades("shop")

        assert (await retired.application.verify(retired.database.superuser)).findings == ()

    async def test_a_table_its_group_has_yet_to_protect_is_not_judged(
        self, migrated_groups: GroupedStore
    ) -> None:
        migrated_groups.groups["shop"].add_revision("p1")
        await migrated_groups.break_by_hand(*_UNPROTECTED_WATCHES)
        migrated_groups.groups["engine"].add_revision("r1")

        await migrated_groups.upgrades("engine")

        assert await migrated_groups.history("engine") == ("r1",)

    async def test_a_key_to_a_table_its_group_has_yet_to_scope_waits_for_that_group(
        self, declare_groups: DeclareGroups
    ) -> None:
        store = await declare_groups(engine=SHARED_ENGINE, shop=PINS)
        for group in ("engine", "shop"):
            await store.migrates(group)
        release = store.reading(SCOPED_ENGINE, PINS, engine=SCOPED_ENGINE)
        release.groups["engine"].add_revision("r1")
        release.groups["engine"].add_revision(
            "r2", "ALTER TABLE {s}.sources ADD COLUMN company text NOT NULL"
        )
        await release.upgrades("engine", "r1")
        upgrade = release.upgrades("engine")

        with pytest.raises(ConfigError, match="table pins, check fk.boundary"):
            await upgrade

        assert await release.history("engine") == ("r1",)

    @pytest.mark.parametrize(
        ("opened", "check"),
        [
            ("CREATE POLICY leak ON {s}.watches_p202601 USING (true)", "table.policies"),
            ("GRANT SELECT ON {s}.watches_p202601 TO {s}_readers", "group.privileges"),
        ],
        ids=["policy", "grant"],
    )
    @pytest.mark.parametrize(
        "packages", [(ENGINE, SHOP), (ENGINE, _OFFERS)], ids=["declared", "retired"]
    )
    async def test_an_open_partition_of_a_group_behind_is_refused(
        self,
        migrated_groups: GroupedStore,
        packages: tuple[str, ...],
        opened: str,
        check: str,
    ) -> None:
        database = migrated_groups.database
        await PartitionRun.ensure_range_partitions(
            database.migrator, migrated_groups.application, Watch, JANUARY, MARCH
        )
        behind = migrated_groups.reading(*packages)
        behind.groups["shop"].add_revision("p1")
        await behind.break_by_hand(opened)
        behind.groups["engine"].add_revision("r1")
        upgrade = behind.upgrades("engine")

        with pytest.raises(ConfigError, match=f"table watches_p202601, check {check}"):
            await upgrade

    async def test_a_partition_of_a_group_at_head_keeps_its_model_rules(
        self, migrated_groups: GroupedStore
    ) -> None:
        database = migrated_groups.database
        await PartitionRun.ensure_range_partitions(
            database.migrator, migrated_groups.application, Watch, JANUARY, MARCH
        )
        migrated_groups.groups["engine"].add_revision("r1")
        migrated_groups.groups["engine"].add_revision("r2")
        await migrated_groups.break_by_hand("GRANT SELECT ON {s}.watches_p202601 TO {s}_ro")
        upgrade = migrated_groups.upgrades("engine", "r1")

        with pytest.raises(ConfigError, match="table watches_p202601, check grant.undeclared"):
            await upgrade

    @pytest.mark.parametrize(
        ("running", "pending"),
        [("shop", ()), ("shop", (("shop", "r2"),)), ("engine", (("shop", "p1"),))],
        ids=["shop-at-head", "shop-before-head", "engine-while-shop-behind"],
    )
    async def test_a_revision_that_grants_too_much_is_not_committed(
        self,
        migrated_groups: GroupedStore,
        running: str,
        pending: tuple[tuple[str, str], ...],
    ) -> None:
        grant = "GRANT DELETE ON {s}.jobs TO {s}_readers"
        migrated_groups.groups[running].add_revision("r1", grant)
        for group, revision in pending:
            migrated_groups.groups[group].add_revision(revision)
        applied = await migrated_groups.history(running)
        upgrade = migrated_groups.upgrades(running)

        with pytest.raises(ConfigError, match="table jobs, check group.privileges"):
            await upgrade

        database = migrated_groups.database
        held = await database.superuser_user.scalars(
            _PRIVILEGES,
            schema=database.schema,
            table="jobs",
            grantee=f"{database.schema}_readers",
        )
        assert (held, await migrated_groups.history(running)) == (("SELECT",), applied)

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
        shop.add_revision("s2")

        await grouped.upgrades("shop")

        report = await grouped.application.verify(database.superuser)
        assert (granted, await grouped.history("shop"), report.findings) == (
            ("SELECT",),
            ("s2",),
            (),
        )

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

    @pytest.mark.parametrize("user", ["nightly", "setup"], ids=["read-all", "write-all"])
    async def test_an_all_rows_user_only_reads_each_version_table(
        self, grouped: GroupedStore, user: str
    ) -> None:
        await grouped.migrates("engine")
        database = grouped.database

        held = [
            await database.superuser_user.scalars(
                _PRIVILEGES,
                schema=database.schema,
                table=f"alembic_version_{group}",
                grantee=f"{database.schema}_{user}",
            )
            for group in ("engine", "shop")
        ]

        assert held == [("SELECT",), ("SELECT",)]
