"""``SchemaReview`` compares the catalogue with the models, without the guard's registry."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.rls.findings import Finding
from tests.integration.rls.apps import audit_only
from tests.integration.rls.conftest import (
    BootstrapFactory,
    MigratedSchema,
    ReviewedSchema,
    Trees,
    application_for,
)

pytestmark = pytest.mark.integration

PARTITION = "note_events_p202601"
REVOKE_READ = "REVOKE SELECT ON {s}.notes FROM {s}_readers"
GRANT_READ = "GRANT SELECT ON {s}.notes TO {s}_readers"
AS_OWNER = "SET LOCAL ROLE {s}_owner"
VIEW = "CREATE VIEW {s}.published AS SELECT * FROM {s}.notes"
PARK = "ALTER TABLE {s}.note_items RENAME TO parked"
UNPARK = "ALTER TABLE {s}.parked RENAME TO note_items"
INDEX = "CREATE INDEX CONCURRENTLY bodies ON {s}.notes (body)"
SNEAKY = "CREATE TABLE {s}.sneaky (id int)"


class TestSchemaReview:
    async def test_scopes_declared_in_another_order_than_the_columns_are_clean(
        self, reviewed_devices: ReviewedSchema
    ) -> None:
        await reviewed_devices.break_by_hand(
            "SELECT loom_guard_{s}.open_hatch()",
            "SET LOCAL search_path = loom_guard_{s}, pg_catalog",
            "CREATE TEMP TABLE kept ON COMMIT DROP AS SELECT scopes, privileges "
            "FROM scoped_table WHERE rel = '{s}.gateways'::regclass",
            "SELECT unprotect_scoped_table('{s}.gateways')",
            "ALTER TABLE {s}.gateways DROP COLUMN zone",
            "ALTER TABLE {s}.gateways ADD COLUMN zone varchar(36) NOT NULL",
            "SELECT protect_scoped_table('{s}.gateways', scopes, privileges) FROM kept",
        )

        assert await reviewed_devices.findings() == []

    async def test_a_created_schema_with_partitions_is_clean(
        self, reviewed_notes: ReviewedSchema
    ) -> None:
        assert await reviewed_notes.findings() == []

    @pytest.mark.parametrize(
        ("statements", "table", "check"),
        [
            pytest.param(
                ["ALTER SCHEMA {s} OWNER TO CURRENT_USER"],
                None,
                "schema.owner",
                id="schema owner",
            ),
            pytest.param(
                ["ALTER TABLE {s}.notes OWNER TO CURRENT_USER"],
                "notes",
                "relation.owner",
                id="table owner",
            ),
            pytest.param(
                ["CREATE MATERIALIZED VIEW {s}.copies AS SELECT 1 AS one"],
                "copies",
                "materialized_view",
                id="materialized view",
            ),
            pytest.param(
                ["CREATE RULE keep AS ON DELETE TO {s}.notes DO INSTEAD NOTHING"],
                "notes",
                "table.rules",
                id="rule",
            ),
            pytest.param(
                ["GRANT SELECT (body) ON {s}.notes TO {s}_readers"],
                "notes",
                "table.column_grants",
                id="column grant",
            ),
            pytest.param(
                ["ALTER TABLE {s}.notes NO FORCE ROW LEVEL SECURITY"],
                "notes",
                "table.rls",
                id="not forced",
            ),
            pytest.param(
                ["ALTER TABLE {s}.notes DISABLE ROW LEVEL SECURITY"],
                "notes",
                "table.rls",
                id="not enabled",
            ),
            pytest.param(
                [f"ALTER TABLE {{s}}.{PARTITION} DISABLE ROW LEVEL SECURITY"],
                PARTITION,
                "table.rls",
                id="partition not enabled",
            ),
            pytest.param(
                [f"DROP POLICY loom_select ON {{s}}.{PARTITION}"],
                PARTITION,
                "table.policies",
                id="partition without a policy",
            ),
            pytest.param(
                ["DROP POLICY loom_delete ON {s}.notes"],
                "notes",
                "table.policies",
                id="missing policy",
            ),
            pytest.param(
                ["CREATE POLICY extra ON {s}.notes USING (true)"],
                "notes",
                "table.policies",
                id="extra policy",
            ),
            pytest.param(
                ["ALTER POLICY loom_select ON {s}.notes USING (true)"],
                "notes",
                "table.policies",
                id="policy expression",
            ),
            pytest.param(
                ["ALTER POLICY loom_insert ON {s}.notes WITH CHECK (true)"],
                "notes",
                "table.policies",
                id="policy check expression",
            ),
            pytest.param(
                ["ALTER POLICY loom_select ON {s}.notes TO {s}_readers"],
                "notes",
                "table.policies",
                id="policy roles",
            ),
            pytest.param(
                [
                    "DROP POLICY loom_delete ON {s}.notes",
                    "CREATE POLICY loom_delete ON {s}.notes AS RESTRICTIVE FOR DELETE USING (true)",
                ],
                "notes",
                "table.policies",
                id="restrictive policy",
            ),
            pytest.param(
                ["ALTER TABLE {s}.notes RENAME COLUMN editor TO author"],
                "notes",
                "table.scope_column",
                id="scope column",
            ),
            pytest.param(
                [
                    "CREATE UNIQUE INDEX ids ON {s}.notes (id)",
                    "ALTER TABLE {s}.note_items ADD CONSTRAINT loose FOREIGN KEY (note_id) "
                    "REFERENCES {s}.notes (id)",
                ],
                "note_items",
                "fk.boundary",
                id="foreign key without the boundary",
            ),
            pytest.param(
                [
                    "ALTER TABLE {s}.note_items ADD CONSTRAINT nulled FOREIGN KEY "
                    "(owner_id, note_id) REFERENCES {s}.notes (owner_id, id) ON DELETE SET NULL"
                ],
                "note_items",
                "fk.action",
                id="foreign key action",
            ),
            pytest.param(
                [
                    "CREATE TABLE {s}.loose (owner_id varchar(36), note_id int, "
                    "FOREIGN KEY (owner_id, note_id) REFERENCES {s}.notes (owner_id, id))"
                ],
                "loose",
                "fk.unscoped",
                id="foreign key from an unscoped table",
            ),
            pytest.param(
                [
                    "CREATE TABLE {s}.extra (id int)",
                    "ALTER TABLE {s}.extra ENABLE ROW LEVEL SECURITY",
                ],
                "extra",
                "table.undeclared",
                id="undeclared protection",
            ),
            pytest.param([REVOKE_READ], "notes", "group.privileges", id="missing group grant"),
            pytest.param(
                ["GRANT SELECT ON {s}.notes TO {s}_rw"],
                "notes",
                "grant.undeclared",
                id="user grant",
            ),
            pytest.param(
                ["GRANT TRUNCATE ON {s}.notes TO {s}_ops"],
                "notes",
                "grant.undeclared",
                id="bypass truncate",
            ),
        ],
    )
    async def test_a_change_made_by_hand_is_named(
        self,
        reviewed_notes: ReviewedSchema,
        statements: list[str],
        table: str | None,
        check: str,
    ) -> None:
        await reviewed_notes.break_by_hand(*statements)

        findings = await reviewed_notes.findings()

        assert (table, check) in {(f.table, f.check) for f in findings}, findings

    async def test_a_finding_names_the_index_and_the_missing_column(
        self, reviewed_notes: ReviewedSchema
    ) -> None:
        await reviewed_notes.break_by_hand("CREATE UNIQUE INDEX bodies ON {s}.notes (body)")

        findings = await reviewed_notes.findings()

        assert findings == [
            Finding("notes", "index.boundary", "bodies includes owner_id", "bodies lacks owner_id")
        ]

    async def test_verify_as_the_migrator_names_a_table_it_no_longer_owns(
        self, reviewed_notes: ReviewedSchema
    ) -> None:
        await reviewed_notes.break_by_hand("ALTER TABLE {s}.notes OWNER TO CURRENT_USER")

        report = await reviewed_notes.application.verify(reviewed_notes.database.migrator)

        assert "relation.owner" in report.failed_checks

    async def test_before_head_only_the_catalogue_rules_apply(
        self, reviewed_notes: ReviewedSchema
    ) -> None:
        await reviewed_notes.break_by_hand(
            REVOKE_READ,
            "ALTER TABLE {s}.notes NO FORCE ROW LEVEL SECURITY",
            "ALTER TABLE {s}.note_items DISABLE ROW LEVEL SECURITY",
            "SET LOCAL ROLE {s}_owner",
            "CREATE TABLE {s}.forced (id int)",
            "ALTER TABLE {s}.forced FORCE ROW LEVEL SECURITY",
            "CREATE TABLE {s}.ruled (id int)",
            "CREATE POLICY anyone ON {s}.ruled USING (true)",
            "RESET ROLE",
        )

        findings = await reviewed_notes.findings(at_head=False)

        assert [(f.table, f.check) for f in findings] == [
            ("forced", "table.rls"),
            ("note_items", "table.rls"),
            ("notes", "table.rls"),
            ("ruled", "table.rls"),
        ]

    @pytest.mark.parametrize("at_head", [True, False], ids=["at head", "before head"])
    async def test_a_partition_in_another_schema_is_refused_at_any_depth(
        self, reviewed_notes: ReviewedSchema, at_head: bool
    ) -> None:
        schema = reviewed_notes.database.schema
        await reviewed_notes.break_by_hand(
            "CREATE SCHEMA {s}_other",
            "CREATE TABLE {s}_other.quarter PARTITION OF {s}.note_events "
            "FOR VALUES FROM ('2026-03-01') TO ('2026-06-01') PARTITION BY RANGE (at)",
            "CREATE TABLE {s}_other.march PARTITION OF {s}_other.quarter "
            "FOR VALUES FROM ('2026-03-01') TO ('2026-04-01')",
        )

        findings = await reviewed_notes.findings(at_head=at_head)

        assert findings == [
            Finding(
                f"{schema}_other.march",
                "partition.schema",
                f"a partition of quarter in schema {schema}",
                f"in schema {schema}_other",
            ),
            Finding(
                f"{schema}_other.quarter",
                "partition.schema",
                f"a partition of note_events in schema {schema}",
                f"in schema {schema}_other",
            ),
        ]

    @pytest.mark.parametrize(
        ("statements", "check", "subject", "held"),
        [
            pytest.param(
                [
                    "CREATE ROLE {s}_mid",
                    "GRANT {s}_owner TO {s}_mid",
                    "CREATE ROLE {s}_extra",
                    "GRANT {s}_mid TO {s}_extra",
                ],
                "membership.owner",
                "members of {s}_owner besides {s}_migrator",
                "['{s}_extra', '{s}_mid']",
                id="owner through another role",
            ),
            pytest.param(
                ["ALTER ROLE {s}_ro CREATEROLE", "GRANT {s}_owner TO {s}_ro"],
                "membership.owner",
                "members of {s}_owner besides {s}_migrator",
                "['{s}_ro']",
                id="declared user with CREATEROLE",
            ),
            pytest.param(
                ["CREATE ROLE {s}_mid", "GRANT {s}_ops TO {s}_mid", "GRANT {s}_mid TO {s}_ro"],
                "membership.bypass",
                "{s}_ro",
                "['{s}_ops']",
                id="group member in a bypass role",
            ),
        ],
    )
    @pytest.mark.usefixtures("outsider_roles")
    async def test_a_membership_around_row_security_is_named_before_head_too(
        self,
        reviewed_notes: ReviewedSchema,
        statements: list[str],
        check: str,
        subject: str,
        held: str,
    ) -> None:
        schema = reviewed_notes.database.schema
        await reviewed_notes.break_by_hand(*statements)

        findings = await reviewed_notes.findings(at_head=False)

        assert findings == [
            Finding(
                None,
                check,
                f"{subject.format(s=schema)}: []",
                f"{subject.format(s=schema)}: {held.format(s=schema)}",
            )
        ]

    @pytest.mark.usefixtures("outsider_roles")
    async def test_an_undeclared_role_that_creates_roles_administers_them(
        self, reviewed_notes: ReviewedSchema
    ) -> None:
        await reviewed_notes.break_by_hand(
            "CREATE ROLE {s}_admin CREATEROLE",
            "GRANT {s}_owner, {s}_readers, {s}_ops TO {s}_admin",
        )

        assert await reviewed_notes.findings() == []

    @pytest.mark.parametrize(
        ("statements", "view", "grantee"),
        [
            pytest.param(
                [AS_OWNER, VIEW, "GRANT SELECT ON {s}.published TO {s}_extra"],
                "published",
                "{s}_extra",
                id="direct",
            ),
            pytest.param(
                [
                    AS_OWNER,
                    VIEW,
                    "CREATE VIEW {s}.again AS SELECT * FROM {s}.published",
                    "GRANT SELECT ON {s}.again TO {s}_extra",
                ],
                "again",
                "{s}_extra",
                id="through another view",
            ),
            pytest.param(
                [AS_OWNER, VIEW, "GRANT SELECT (body) ON {s}.published TO PUBLIC"],
                "published",
                "PUBLIC",
                id="a column to PUBLIC",
            ),
            pytest.param(
                [
                    "CREATE SCHEMA {s}_other",
                    "CREATE VIEW {s}_other.published AS SELECT * FROM {s}.notes",
                    "GRANT SELECT ON {s}_other.published TO PUBLIC",
                ],
                "{s}_other.published",
                "PUBLIC",
                id="in another schema",
            ),
        ],
    )
    @pytest.mark.usefixtures("outsider_roles")
    async def test_a_published_view_over_a_scoped_table_is_named_before_head_too(
        self, reviewed_notes: ReviewedSchema, statements: list[str], view: str, grantee: str
    ) -> None:
        schema = reviewed_notes.database.schema
        await reviewed_notes.break_by_hand("CREATE ROLE {s}_extra", *statements, "RESET ROLE")

        findings = await reviewed_notes.findings(at_head=False)

        assert findings == [
            Finding(
                view.format(s=schema),
                "view.published",
                "no grant to an undeclared role: it reads table notes",
                f"granted to {grantee.format(s=schema)}",
            )
        ]

    @pytest.mark.parametrize(
        "statements",
        [
            pytest.param(
                [VIEW, "GRANT SELECT ON {s}.published TO {s}_readers, {s}_ro, {s}_ops"],
                id="declared roles",
            ),
            pytest.param(
                [
                    "CREATE TABLE {s}.plain (id int)",
                    "CREATE VIEW {s}.published AS SELECT * FROM {s}.plain",
                    "GRANT SELECT ON {s}.published TO PUBLIC",
                ],
                id="a table without row security",
            ),
        ],
    )
    async def test_other_views_may_be_granted(
        self, reviewed_notes: ReviewedSchema, statements: list[str]
    ) -> None:
        await reviewed_notes.break_by_hand(AS_OWNER, *statements, "RESET ROLE")

        assert await reviewed_notes.findings() == []

    @pytest.mark.parametrize(
        ("statement", "check"),
        [
            pytest.param(REVOKE_READ, "group.privileges", id="grant"),
            pytest.param(
                "ALTER TABLE {s}.notes NO FORCE ROW LEVEL SECURITY", "table.rls", id="forced"
            ),
        ],
    )
    async def test_verify_reports_a_difference_once(
        self, reviewed_notes: ReviewedSchema, statement: str, check: str
    ) -> None:
        await reviewed_notes.break_by_hand(statement)

        report = await reviewed_notes.application.verify(reviewed_notes.database.superuser)

        assert [f.check for f in report.findings if f.check != "assertion"] == [check]


class TestSchemaReviewInMigrations:
    async def test_a_revision_before_head_may_differ_from_the_models(
        self, migrated_notes: MigratedSchema
    ) -> None:
        migrated_notes.add_revision("r1", REVOKE_READ)
        migrated_notes.add_revision("r2", GRANT_READ)

        await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        assert await migrated_notes.applied() == "r2"

    async def test_the_revision_that_reaches_head_must_match_the_models(
        self, migrated_notes: MigratedSchema
    ) -> None:
        initial = await migrated_notes.applied()
        migrated_notes.add_revision("r1", REVOKE_READ)

        with pytest.raises(ConfigError, match="table notes, check group.privileges"):
            await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        assert await migrated_notes.applied() == initial

    @pytest.mark.parametrize(
        "run",
        [pytest.param(command.upgrade, id="upgrade"), pytest.param(command.stamp, id="stamp")],
    )
    async def test_a_command_with_nothing_pending_reviews_the_schema(
        self, migrated_notes: MigratedSchema, run: Callable[[Config, str], None]
    ) -> None:
        await migrated_notes.reviewed.break_by_hand(REVOKE_READ)

        with pytest.raises(ConfigError, match="table notes, check group.privileges"):
            await asyncio.to_thread(run, migrated_notes.config, "head")

    async def test_a_stamp_to_head_of_a_matching_schema_passes(
        self, migrated_notes: MigratedSchema
    ) -> None:
        migrated_notes.add_revision("r1")

        await asyncio.to_thread(command.stamp, migrated_notes.config, "head")

        assert await migrated_notes.applied() == "r1"

    @pytest.mark.parametrize(
        "run",
        [
            pytest.param(command.check, id="check"),
            pytest.param(
                lambda config: command.revision(config, "next", autogenerate=True),
                id="autogenerate",
            ),
        ],
    )
    async def test_commands_that_compare_the_models_do_not_review(
        self, migrated_notes: MigratedSchema, run: Callable[[Config], object]
    ) -> None:
        await migrated_notes.reviewed.break_by_hand(REVOKE_READ)

        await asyncio.to_thread(run, migrated_notes.config)

    async def test_a_downgrade_applies_no_model_rule(self, migrated_notes: MigratedSchema) -> None:
        initial = await migrated_notes.applied()
        migrated_notes.add_revision("r1")
        await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")
        await migrated_notes.reviewed.break_by_hand(REVOKE_READ)

        await asyncio.to_thread(command.downgrade, migrated_notes.config, "-1")

        assert await migrated_notes.applied() == initial

    async def test_a_schema_without_scoped_tables_upgrades(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database(audit_only.SCHEMA)
        application = application_for(audit_only, database, tmp_path)
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "initial", autogenerate=True)

        await asyncio.to_thread(command.upgrade, config, "head")

        assert (await application.verify(database.superuser)).findings == ()

    @pytest.mark.parametrize(
        "statements",
        [
            pytest.param((PARK,), id="renamed"),
            pytest.param(
                (
                    "SELECT loom_guard_{s}.open_hatch()",
                    "SELECT loom_guard_{s}.unprotect_scoped_table('{s}.note_items')",
                    "DROP TABLE {s}.note_items",
                ),
                id="dropped",
            ),
        ],
    )
    async def test_a_revision_keeps_the_model_tables_the_run_started_with(
        self, migrated_notes: MigratedSchema, statements: tuple[str, ...]
    ) -> None:
        initial = await migrated_notes.applied()
        migrated_notes.add_revision("r1", *statements)
        migrated_notes.add_revision("r2")

        with pytest.raises(ConfigError, match="revision r1 removes tables .*: note_items;"):
            await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        assert await migrated_notes.applied() == initial
        assert await migrated_notes.reviewed.findings() == []

    async def test_a_history_may_replay_a_table_removed_and_created_later(
        self, migrated_notes: MigratedSchema
    ) -> None:
        await asyncio.to_thread(command.downgrade, migrated_notes.config, "base")
        migrated_notes.add_revision("r1", PARK)
        migrated_notes.add_revision("r2", UNPARK)

        await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        assert await migrated_notes.applied() == "r2"

    async def test_a_downgrade_may_remove_a_model_table(
        self, migrated_notes: MigratedSchema
    ) -> None:
        initial = await migrated_notes.applied()
        migrated_notes.add_revision("r1", undo=(PARK,))
        await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        await asyncio.to_thread(command.downgrade, migrated_notes.config, "-1")

        assert await migrated_notes.applied() == initial

    @pytest.mark.parametrize(
        "before",
        [
            pytest.param((), id="nothing before"),
            pytest.param(("SELECT count(*) FROM {s}.notes",), id="a read before"),
        ],
    )
    async def test_concurrent_index_statements_run_outside_the_transaction(
        self, migrated_notes: MigratedSchema, before: tuple[str, ...]
    ) -> None:
        migrated_notes.add_revision(
            "r1",
            *before,
            outside=(
                INDEX,
                "REINDEX INDEX CONCURRENTLY {s}.bodies",
                "DROP INDEX CONCURRENTLY {s}.bodies",
                "CREATE UNIQUE INDEX CONCURRENTLY owned ON {s}.notes (owner_id, body)",
            ),
        )

        await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        assert await migrated_notes.applied() == "r1"

    @pytest.mark.parametrize(
        ("before", "outside", "refusal"),
        [
            pytest.param((), (SNEAKY,), "move 'CREATE TABLE .* out of the block", id="inside"),
            pytest.param((SNEAKY,), (INDEX,), "to a revision of their own", id="before"),
        ],
    )
    async def test_a_change_the_review_would_not_precede_is_refused(
        self,
        migrated_notes: MigratedSchema,
        before: tuple[str, ...],
        outside: tuple[str, ...],
        refusal: str,
    ) -> None:
        database = migrated_notes.reviewed.database
        initial = await migrated_notes.applied()
        migrated_notes.add_revision("r1", *before, outside=outside)

        with pytest.raises(ConfigError, match=refusal):
            await asyncio.to_thread(command.upgrade, migrated_notes.config, "head")

        assert await migrated_notes.applied() == initial
        assert not await database.superuser_user.scalar(
            f"SELECT to_regclass('{database.schema}.sneaky') IS NOT NULL"
        )
