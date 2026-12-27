"""Scoped tables protected by their owner, migrated through Alembic without a guard."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping

import pytest
from alembic import command
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import StoreSchema
from tests.integration.rls.conftest import MigratedSchema, ScopedDatabase
from tests.integration.rls.plain.conftest import (
    APP,
    DRAFTS,
    AccountingConfig,
    AsAgent,
    Migrate,
    Provision,
    Serve,
)

pytestmark = pytest.mark.integration

SALES = {"company": "acme", "subsidiary": "north", "department": "sales"}
_PROTECTION = (
    "SELECT concat_ws(' ', tablename, policyname, cmd, "
    "replace(roles::text, :schema, 's'), qual, with_check) FROM pg_policies "
    "WHERE schemaname = :schema "
    "UNION ALL SELECT concat_ws(' ', c.relname, c.relrowsecurity, c.relforcerowsecurity, "
    "replace(c.relacl::text, :schema, 's')) FROM pg_class c JOIN pg_namespace n "
    "ON n.oid = c.relnamespace WHERE n.nspname = :schema AND c.relname NOT LIKE 'alembic%' "
    "AND c.relkind IN ('r', 'S') "
    "UNION ALL SELECT concat_ws(' ', c.relname, t.tgname, t.tgenabled) FROM pg_trigger t "
    "JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND NOT t.tgisinternal ORDER BY 1"
)


class TestScopes:
    @pytest.mark.parametrize(
        ("scopes", "visible"),
        [
            (SALES, {101}),
            (SALES | {"company": "globex"}, {201}),
            ({"subsidiary": "north", "department": "sales"}, set()),
            ({}, set()),
            (SALES | {"department.read": "on"}, {101, 102}),
            (SALES | {"subsidiary.read": "on"}, {101, 103}),
            (SALES | {"company.read": "on"}, {101}),
            ({"company.read": "on", "subsidiary": "north", "department": "sales"}, set()),
        ],
        ids=[
            "own",
            "another-company",
            "no-company",
            "nothing",
            "department-read",
            "subsidiary-read",
            "company-flag",
            "company-flag-alone",
        ],
    )
    async def test_an_agent_reads_what_the_scopes_open(
        self, as_agent: AsAgent, scopes: Mapping[str, str], visible: set[int]
    ) -> None:
        assert await as_agent("SELECT id FROM invoices", scopes) == visible

    @pytest.mark.parametrize(
        ("flags", "updated"),
        [
            ({}, {101}),
            ({"department.read": "on"}, {101}),
            ({"department.write": "on"}, {101}),
            ({"department.read": "on", "department.write": "on"}, {101, 102}),
            ({"company.read": "on", "company.write": "on"}, {101}),
        ],
        ids=["own", "read-opens-no-write", "write-alone-sees-no-more", "both", "company-flags"],
    )
    async def test_an_agent_updates_what_the_scopes_open(
        self, as_agent: AsAgent, flags: Mapping[str, str], updated: set[int]
    ) -> None:
        statement = "UPDATE invoices SET status = 'paid' RETURNING id"

        assert await as_agent(statement, SALES | flags) == updated

    async def test_an_insert_into_another_department_is_refused(self, as_agent: AsAgent) -> None:
        statement = (
            "INSERT INTO invoices (company, subsidiary, department, status, total, iban) "
            "VALUES ('acme', 'north', 'support', 'open', 1, 'ES9') RETURNING id"
        )

        with pytest.raises(DBAPIError, match="row-level security"):
            await as_agent(statement, SALES)


class TestRevisions:
    @pytest.mark.parametrize(
        ("statement", "refusal"),
        [
            (
                "INSERT INTO {s}.invoices VALUES ('acme', 'north', 'sales', 1, 'x', 1, 'x')",
                "row-level security",
            ),
            ("UPDATE {s}.invoices SET status = 'void'", "row-level security"),
            ("DELETE FROM {s}.invoices", "row-level security"),
            ("TRUNCATE {s}.invoices", "TRUNCATE is refused"),
        ],
        ids=["insert", "update", "delete", "truncate"],
    )
    async def test_the_owner_changes_no_row_of_a_protected_table(
        self, books: MigratedSchema, statement: str, refusal: str
    ) -> None:
        books.add_scripted_revision("r1", f"op.execute({statement!r})")

        with pytest.raises(DBAPIError, match=refusal):
            await asyncio.to_thread(command.upgrade, books.config, "head")

    @pytest.mark.parametrize(
        ("statements", "check"),
        [
            (
                (
                    "DROP POLICY loom_select ON {s}.invoices",
                    "CREATE POLICY loom_select ON {s}.invoices FOR SELECT TO PUBLIC USING (true)",
                ),
                "table.policies",
            ),
            (("DROP TRIGGER loom_refuse_truncate ON {s}.invoices",), "table.truncate_trigger"),
            (("ALTER TABLE {s}.invoices NO FORCE ROW LEVEL SECURITY",), "table.rls"),
        ],
        ids=["weakened-policy", "no-truncate-trigger", "not-forced"],
    )
    async def test_a_revision_that_weakens_the_protection_is_refused(
        self, books: MigratedSchema, statements: tuple[str, ...], check: str
    ) -> None:
        books.add_revision("r1", *statements)

        with pytest.raises(ConfigError, match=check):
            await asyncio.to_thread(command.upgrade, books.config, "head")

    async def test_a_scoped_table_is_dropped_once_its_model_is_gone(
        self, migrate: Migrate, accounting_config: AccountingConfig
    ) -> None:
        books = await migrate(APP, DRAFTS)
        database = books.reviewed.database
        books.add_scripted_revision("r1", "op.drop_table('drafts')")
        remaining = StoreSchema.from_config(str(accounting_config(database, APP)))
        config = books.trees.config(books.trees.structural, database.migrator)
        config.attributes["loom.store_schema"] = remaining

        await asyncio.to_thread(command.upgrade, config, "head")

        assert await database.superuser_user.scalar(
            "SELECT to_regclass(:name) IS NULL", name=f"{database.schema}.drafts"
        )


class TestCreatedAndServed:
    async def test_create_tables_protects_as_the_migration_does(
        self, books: MigratedSchema, provision: Provision, accounting_config: AccountingConfig
    ) -> None:
        created: ScopedDatabase = await provision()
        application = StoreSchema.from_config(str(accounting_config(created)))

        await application.create_tables(created.migrator)

        migrated = books.reviewed.database
        snapshots = [
            await database.superuser_user.scalars(_PROTECTION, schema=database.schema)
            for database in (migrated, created)
        ]
        assert snapshots[0] == snapshots[1]

    async def test_the_migrated_schema_checks_verifies_and_serves(
        self, books: MigratedSchema, serve: Serve
    ) -> None:
        application = books.reviewed.application

        await asyncio.to_thread(application.check, books.config)
        report = await application.verify(books.reviewed.database.superuser)
        await serve()

        assert report.findings == ()

    async def test_the_application_refuses_to_start_without_a_policy(
        self, books: MigratedSchema, serve: Serve
    ) -> None:
        database = books.reviewed.database
        await database.superuser_user.execute(
            f"DROP POLICY loom_update ON {database.schema}.invoices"
        )

        with pytest.raises(ConfigError, match="table.policies invoices"):
            await serve()
