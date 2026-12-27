"""Range-partitioned scoped tables without a guard: closed partitions, read through the parent."""

from __future__ import annotations

import asyncio
import datetime as dt
from collections.abc import Mapping

import pytest
from alembic import command
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.rls import PartitionRun
from tests.integration.rls.conftest import MigratedSchema, ReviewedSchema
from tests.integration.rls.plain.conftest import (
    APP,
    JANUARY,
    MARCH,
    PAYMENTS,
    PAYMENTS_BY_DEPARTMENT,
    AgentOf,
    AsAgent,
    Autogenerate,
    ConfigOf,
)

pytestmark = pytest.mark.integration

ACME = {"company": "acme"}
FEBRUARY = dt.date(2026, 2, 1)
MAY = dt.date(2026, 5, 1)
JUNE = dt.date(2026, 6, 1)
_BY_HAND = (
    "CREATE TABLE {s}.payments_p202605 PARTITION OF {s}.payments "
    "FOR VALUES FROM ('2026-05-01') TO ('2026-06-01')"
)
_CLOSED_BY_HAND = (
    _BY_HAND,
    "ALTER TABLE {s}.payments_p202605 ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE {s}.payments_p202605 FORCE ROW LEVEL SECURITY",
    "CREATE TRIGGER loom_refuse_truncate BEFORE TRUNCATE ON {s}.payments_p202605 "
    "FOR EACH STATEMENT EXECUTE FUNCTION {s}.loom_refuse_truncate()",
    "ALTER TABLE {s}.payments_p202605 ENABLE ALWAYS TRIGGER loom_refuse_truncate",
)
_PROTECTED_BY_HAND = (
    f"op.execute({_BY_HAND!r})\n"
    "op.protect_scoped_table('payments_p202605', "
    "[{'col': 'company', 'scope': 'company', 'boundary': True}], "
    "['SELECT', 'INSERT', 'UPDATE', 'DELETE'])"
)
_DISABLED_TRIGGER = (
    *_CLOSED_BY_HAND,
    "ALTER TABLE {s}.payments_p202605 DISABLE TRIGGER loom_refuse_truncate",
)
_UNPROTECTED = [
    pytest.param((_BY_HAND,), "table.rls", id="bare"),
    pytest.param(
        (*_CLOSED_BY_HAND, "CREATE POLICY loom_select ON {s}.payments_p202605 USING (true)"),
        "table.policies",
        id="copied-policy",
    ),
    pytest.param(
        (*_CLOSED_BY_HAND, "GRANT SELECT ON {s}.payments_p202605 TO {s}_readers"),
        "group.privileges",
        id="group-grant",
    ),
    pytest.param(
        (*_CLOSED_BY_HAND, "GRANT SELECT ON {s}.payments_p202605 TO PUBLIC"),
        "grant.undeclared",
        id="public-grant",
    ),
    pytest.param(_DISABLED_TRIGGER, "table.truncate_trigger", id="disabled-trigger"),
]


class TestClosedPartitions:
    @pytest.mark.parametrize(
        "statement",
        [
            "SELECT id FROM payments_p202601",
            "INSERT INTO payments_p202601 VALUES ('acme', '2026-01-11', 9, 'x') RETURNING id",
            "UPDATE payments_p202601 SET department = 'x' RETURNING id",
            "DELETE FROM payments_p202601 RETURNING id",
            "TRUNCATE payments_p202601",
        ],
        ids=["select", "insert", "update", "delete", "truncate"],
    )
    async def test_a_partition_is_denied_to_the_application(
        self, as_clerk: AsAgent, statement: str
    ) -> None:
        with pytest.raises(DBAPIError, match="permission denied"):
            await as_clerk(statement, ACME)

    @pytest.mark.usefixtures("granted_by_hand")
    async def test_a_grant_given_by_hand_shows_no_row(self, as_clerk: AsAgent) -> None:
        assert await as_clerk("SELECT id FROM payments_p202601", ACME) == set()

    @pytest.mark.usefixtures("granted_by_hand")
    async def test_a_grant_given_by_hand_opens_no_insert(self, as_clerk: AsAgent) -> None:
        insert = "INSERT INTO payments_p202601 VALUES ('acme', '2026-01-11', 9, 'x')"

        with pytest.raises(DBAPIError, match="row-level security"):
            await as_clerk(insert, ACME)


class TestThroughTheParent:
    @pytest.mark.parametrize(
        ("statement", "returned"),
        [
            ("SELECT id FROM payments", {1, 2}),
            ("UPDATE payments SET department = 'x' RETURNING id", {1, 2}),
            (
                "UPDATE payments SET paid_on = '2026-02-20' WHERE id = 1 RETURNING id",
                {1},
            ),
            (
                "INSERT INTO payments VALUES ('acme', '2026-02-11', 9, 'x') RETURNING id",
                {9},
            ),
        ],
        ids=["reads-own-company", "updates-own-company", "moves-month", "inserts"],
    )
    async def test_an_agent_works_on_its_company(
        self, as_clerk: AsAgent, statement: str, returned: set[int]
    ) -> None:
        assert await as_clerk(statement, ACME) == returned

    @pytest.mark.parametrize(
        "statement",
        [
            "INSERT INTO payments VALUES ('globex', '2026-01-11', 9, 'x') RETURNING id",
            "UPDATE payments SET company = 'globex' WHERE id = 1 RETURNING id",
        ],
        ids=["insert", "move"],
    )
    async def test_a_row_for_another_company_is_refused(
        self, as_clerk: AsAgent, statement: str
    ) -> None:
        with pytest.raises(DBAPIError, match="row-level security"):
            await as_clerk(statement, ACME)


class TestRevisions:
    @pytest.mark.parametrize(("statements", "check"), _UNPROTECTED)
    async def test_a_partition_not_closed_by_hand_does_not_commit(
        self, ledger: MigratedSchema, statements: tuple[str, ...], check: str
    ) -> None:
        ledger.add_revision("r1", *statements)

        with pytest.raises(ConfigError, match=f"table payments_p202605, check {check}"):
            await asyncio.to_thread(command.upgrade, ledger.config, "head")

    @pytest.mark.parametrize(("statements", "check"), _UNPROTECTED)
    async def test_a_partition_not_closed_by_hand_is_refused_before_head(
        self, ledger: MigratedSchema, statements: tuple[str, ...], check: str
    ) -> None:
        before = await ledger.applied()
        ledger.add_revision("r1", *statements)
        ledger.add_revision("r2", "SELECT 1")

        with pytest.raises(ConfigError, match=f"table payments_p202605, check {check}"):
            await asyncio.to_thread(command.upgrade, ledger.config, "head")

        assert await ledger.applied() == before

    async def test_a_partition_protected_by_hand_is_refused_before_head(
        self, ledger: MigratedSchema
    ) -> None:
        before = await ledger.applied()
        ledger.add_scripted_revision("r1", _PROTECTED_BY_HAND)
        ledger.add_revision("r2", "SELECT 1")

        with pytest.raises(ConfigError, match="table payments_p202605, check table.policies"):
            await asyncio.to_thread(command.upgrade, ledger.config, "head")

        assert await ledger.applied() == before

    async def test_a_revision_keeps_the_partition_it_created_closed(
        self, ledger: MigratedSchema
    ) -> None:
        ledger.add_scripted_revision(
            "r1",
            "op.ensure_range_partitions('payments', '2026-05-01', '2026-06-01')\n"
            "op.execute('CREATE POLICY mine ON {s}.payments_p202605 USING (true)')",
        )
        ledger.add_revision("r2", "SELECT 1")

        with pytest.raises(ConfigError, match="r1 .*table.policies payments_p202605"):
            await asyncio.to_thread(command.upgrade, ledger.config, "head")

    async def test_verify_reports_a_partition_not_closed_outside_a_revision(
        self, ledger: MigratedSchema
    ) -> None:
        database = ledger.reviewed.database
        await database.superuser_user.execute(
            f"SET ROLE {database.schema}_owner",
            *(statement.format(s=database.schema) for statement in _CLOSED_BY_HAND),
            f"GRANT SELECT ON {database.schema}.payments_p202605 TO {database.schema}_readers",
        )

        report = await ledger.reviewed.application.verify(database.superuser)

        assert ("payments_p202605", "group.privileges") in {
            (f.table, f.check) for f in report.findings
        }

    async def test_a_partition_that_drifted_adds_no_operation(
        self, ledger: MigratedSchema, autogenerate: Autogenerate
    ) -> None:
        database = ledger.reviewed.database
        await database.superuser_user.execute(
            f"GRANT SELECT ON {database.schema}.payments_p202601 TO {database.schema}_readers"
        )

        revision = await autogenerate(ledger, APP, PAYMENTS)

        assert revision.operations("upgrade") == ["pass"]

    @pytest.mark.parametrize(
        ("operations", "partitions"),
        [
            (
                "op.ensure_range_partitions('payments', '2026-05-01', '2026-06-01')",
                (
                    "payments_p202601 attached",
                    "payments_p202602 attached",
                    "payments_p202605 attached",
                ),
            ),
            (
                "op.detach_range_partitions('payments', '2026-01-01', '2026-02-01', drop=True)",
                ("payments_p202602 attached",),
            ),
            (
                "op.detach_range_partitions('payments', '2026-01-01', '2026-02-01')",
                ("payments_p202601 detached", "payments_p202602 attached"),
            ),
            ("op.drop_partitions('payments')", ()),
        ],
        ids=["ensure", "detach-drop", "detach", "drop-all"],
    )
    async def test_a_revision_changes_partitions_and_leaves_a_clean_schema(
        self, ledger: MigratedSchema, operations: str, partitions: tuple[str, ...]
    ) -> None:
        database = ledger.reviewed.database
        ledger.add_scripted_revision("r1", operations)

        await asyncio.to_thread(command.upgrade, ledger.config, "head")

        found = await database.superuser_user.scalars(
            "SELECT relname || CASE WHEN relispartition THEN ' attached' ELSE ' detached' END "
            f"FROM pg_class WHERE relnamespace = '{database.schema}'::regnamespace "
            "AND relkind = 'r' AND relname LIKE 'payments_p%' ORDER BY 1"
        )
        assert await ledger.reviewed.findings() == []
        assert found == partitions

    async def test_a_downgrade_drops_the_partitioned_table_with_its_partitions(
        self, ledger: MigratedSchema
    ) -> None:
        database = ledger.reviewed.database

        await asyncio.to_thread(command.downgrade, ledger.config, "base")

        assert await database.superuser_user.scalar(
            "SELECT to_regclass(:name) IS NULL", name=f"{database.schema}.payments_p202601"
        )

    async def test_changing_a_scope_keeps_partitions_closed_and_filters_through_the_parent(
        self, ledger: MigratedSchema, config_of: ConfigOf, agent_of: AgentOf
    ) -> None:
        config = config_of(ledger, APP, PAYMENTS_BY_DEPARTMENT)

        await asyncio.to_thread(command.revision, config, "department", autogenerate=True)
        await asyncio.to_thread(command.upgrade, config, "head")

        visible = await agent_of(ledger)("SELECT id FROM payments", ACME | {"department": "sales"})
        await asyncio.to_thread(config.attributes["loom.store_schema"].check, config)
        assert visible == {1}


class TestPartitionRun:
    async def test_partitions_are_created_once(self, ledger: MigratedSchema) -> None:
        database, application = ledger.reviewed.database, ledger.reviewed.application

        created = await PartitionRun.ensure_range_partitions(
            database.migrator, application, "payments", FEBRUARY, dt.date(2026, 4, 1)
        )
        again = await PartitionRun.ensure_range_partitions(
            database.migrator, application, "payments", JANUARY, dt.date(2026, 4, 1)
        )

        assert (created, again) == (("payments_p202603",), ())
        assert await ledger.reviewed.findings() == []

    @pytest.mark.parametrize(
        "statements",
        [
            ("CREATE TABLE {s}.payments_p202605 (id int)",),
            (_BY_HAND,),
            _DISABLED_TRIGGER,
        ],
        ids=["another-table", "open-partition", "disabled-trigger"],
    )
    async def test_a_name_taken_is_refused(
        self, ledger: MigratedSchema, statements: tuple[str, ...]
    ) -> None:
        database = ledger.reviewed.database
        await database.superuser_user.execute(
            f"SET ROLE {database.schema}_owner",
            *(statement.format(s=database.schema) for statement in statements),
        )
        creating = PartitionRun.ensure_range_partitions(
            database.migrator, ledger.reviewed.application, "payments", MAY, JUNE
        )

        with pytest.raises(DBAPIError, match="exists and is not a protected partition"):
            await creating

    async def test_a_run_that_creates_nothing_leaves_other_grants_alone(
        self, created_ledger: ReviewedSchema
    ) -> None:
        database = created_ledger.database
        await database.superuser_user.execute(
            f"GRANT INSERT ON {database.schema}.invoices TO {database.schema}_nightly"
        )

        created = await PartitionRun.ensure_range_partitions(
            database.migrator, created_ledger.application, "payments", JANUARY, MARCH
        )

        kept = await database.superuser_user.scalar(
            "SELECT has_table_privilege(:user, :table, 'INSERT')",
            user=f"{database.schema}_nightly",
            table=f"{database.schema}.invoices",
        )
        assert (created, kept) == ((), True)

    async def test_the_callers_transaction_decides(
        self, ledger: MigratedSchema, migrator_connection: AsyncConnection
    ) -> None:
        database = ledger.reviewed.database
        transaction = await migrator_connection.begin()

        created = await PartitionRun.ensure_range_partitions(
            migrator_connection, ledger.reviewed.application, "payments", MAY, JUNE
        )
        await transaction.rollback()

        missing = await database.superuser_user.scalar(
            "SELECT to_regclass(:name) IS NULL", name=f"{database.schema}.payments_p202605"
        )
        assert (created, missing) == (("payments_p202605",), True)

    async def test_an_application_user_cannot_create_partitions(
        self, ledger: MigratedSchema
    ) -> None:
        creating = PartitionRun.ensure_range_partitions(
            ledger.reviewed.database.write, ledger.reviewed.application, "payments", MAY, JUNE
        )

        with pytest.raises(ConfigError, match="the migrator must act as"):
            await creating

    async def test_an_all_rows_user_reads_a_new_partition(
        self, created_ledger: ReviewedSchema
    ) -> None:
        database = created_ledger.database

        rows = await database.read_all_user.scalars(
            f"SELECT id FROM {database.schema}.payments_p202601 ORDER BY 1"
        )

        assert rows == (1, 3)
        assert await created_ledger.findings() == []

    @pytest.mark.parametrize(
        ("drop", "exists"), [(False, True), (True, False)], ids=["kept", "dropped"]
    )
    async def test_a_partition_is_detached(
        self, created_ledger: ReviewedSchema, drop: bool, exists: bool
    ) -> None:
        database, application = created_ledger.database, created_ledger.application

        detached = await PartitionRun.detach_range_partitions(
            database.migrator, application, "payments", JANUARY, MARCH, drop=drop
        )

        assert detached == ("payments_p202601", "payments_p202602")
        assert await created_ledger.findings() == []
        assert exists is await database.superuser_user.scalar(
            "SELECT to_regclass(:name) IS NOT NULL", name=f"{database.schema}.payments_p202601"
        )

    @pytest.mark.parametrize(
        "statement",
        ["SELECT id FROM payments_p202601", "DELETE FROM payments_p202601 RETURNING id"],
        ids=["read", "delete"],
    )
    async def test_a_detached_partition_is_denied_to_the_application(
        self, ledger: MigratedSchema, as_clerk: AsAgent, statement: str
    ) -> None:
        await PartitionRun.detach_range_partitions(
            ledger.reviewed.database.migrator,
            ledger.reviewed.application,
            "payments",
            JANUARY,
            FEBRUARY,
        )

        with pytest.raises(DBAPIError, match="permission denied"):
            await as_clerk(statement, ACME)

    @pytest.mark.parametrize(
        "period",
        [{"start": JANUARY, "end": FEBRUARY}, {"start": MAY, "end": JUNE, "drop": True}],
        ids=["detached-already", "missing"],
    )
    async def test_what_is_not_attached_is_skipped(
        self, ledger: MigratedSchema, period: Mapping[str, object]
    ) -> None:
        database, application = ledger.reviewed.database, ledger.reviewed.application
        await PartitionRun.detach_range_partitions(
            database.migrator, application, "payments", JANUARY, FEBRUARY
        )

        detached = await PartitionRun.detach_range_partitions(
            database.migrator, application, "payments", **period
        )

        assert detached == ()

    async def test_a_detached_table_is_not_dropped(self, ledger: MigratedSchema) -> None:
        database, application = ledger.reviewed.database, ledger.reviewed.application
        await PartitionRun.detach_range_partitions(
            database.migrator, application, "payments", JANUARY, FEBRUARY
        )
        dropping = PartitionRun.detach_range_partitions(
            database.migrator, application, "payments", JANUARY, FEBRUARY, drop=True
        )

        with pytest.raises(DBAPIError, match="a detached table is dropped by hand"):
            await dropping
