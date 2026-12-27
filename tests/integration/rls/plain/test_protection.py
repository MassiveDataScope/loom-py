"""Scoped tables protected by their owner, migrated through Alembic without a guard."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping

import pytest
from alembic import command
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import StoreSchema
from tests.integration.rls.conftest import MigratedSchema, ScopedDatabase
from tests.integration.rls.plain.conftest import (
    APP,
    DRAFTS,
    SEALED_PAYOUTS,
    TICKETS_COMPANY,
    TICKETS_PLAIN,
    TICKETS_TEAM,
    AccountingConfig,
    AsAgent,
    ConfigOf,
    Generated,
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
_OPEN_SELECT = (
    "DROP POLICY loom_select ON {s}.invoices",
    "CREATE POLICY loom_select ON {s}.invoices FOR SELECT TO PUBLIC USING (true)",
)
_SCOPES = [
    {"col": name, "scope": name, "on": "both", "boundary": name == "company"}
    for name in ("company", "subsidiary", "department")
]
_REPROTECT = f"""op.unprotect_scoped_table('invoices')
op.alter_column('invoices', 'status', nullable=True)
op.protect_scoped_table('invoices', {_SCOPES!r}, ['SELECT', 'INSERT', 'UPDATE', 'DELETE'])"""
_RECREATE = """op.execute('DROP TABLE {s}.invoices')
op.execute('CREATE TABLE {s}.invoices (company text NOT NULL, subsidiary text, '
    'department text, id serial, status text, total int, iban text)')"""
_WEAKEN = "\n".join(f"op.execute({statement!r})" for statement in _OPEN_SELECT)
_PROTECT_EXTRA = f"""op.execute('CREATE TABLE {{s}}.extra (company text NOT NULL)')
op.protect_scoped_table('extra', {_SCOPES[:1]!r}, ['SELECT'])"""


@pytest.fixture
def select_policy(books: MigratedSchema) -> Callable[[], Awaitable[object]]:
    """The read predicate of the invoices, as Postgres prints it."""
    database = books.reviewed.database

    async def read() -> object:
        return await database.superuser_user.scalar(
            "SELECT qual FROM pg_policies WHERE schemaname = :schema "
            "AND tablename = 'invoices' AND policyname = 'loom_select'",
            schema=database.schema,
        )

    return read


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


class TestProtectionAcrossRevisions:
    @pytest.mark.parametrize("target", ["head", "r1"])
    async def test_a_weakened_policy_is_never_committed(
        self,
        books: MigratedSchema,
        select_policy: Callable[[], Awaitable[object]],
        target: str,
    ) -> None:
        before = await books.applied()
        policy = await select_policy()
        books.add_revision("r1", *_OPEN_SELECT)
        books.add_revision("r2", "SELECT 1 / 0")

        with pytest.raises(ConfigError, match="r1 .*table.policies invoices"):
            await asyncio.to_thread(command.upgrade, books.config, target)

        assert (await books.applied(), await select_policy()) == (before, policy)

    @pytest.mark.parametrize(
        ("upgrade", "check"),
        [
            (f"{_RECREATE}\nop.execute('GRANT SELECT ON {{s}}.invoices TO {{s}}_readers')", "rls"),
            (f"{_REPROTECT}\n{_WEAKEN}", "policies"),
        ],
        ids=["recreated-unprotected", "protected-then-weakened"],
    )
    async def test_a_revision_keeps_what_it_protects(
        self,
        books: MigratedSchema,
        select_policy: Callable[[], Awaitable[object]],
        upgrade: str,
        check: str,
    ) -> None:
        before = await books.applied()
        policy = await select_policy()
        books.add_scripted_revision("r1", upgrade)
        books.add_revision("r2", "SELECT 1 / 0")

        with pytest.raises(ConfigError, match=f"r1 .*table.{check} invoices"):
            await asyncio.to_thread(command.upgrade, books.config, "r1")

        assert (await books.applied(), await select_policy()) == (before, policy)

    @pytest.mark.parametrize(
        "revisions",
        [
            (f"{_RECREATE}\n{_REPROTECT.partition(chr(10))[2]}",),
            (_PROTECT_EXTRA, "op.rename_table('extra', 'moved', schema='{s}')"),
            (_PROTECT_EXTRA, "op.execute('DROP TABLE {s}.extra')"),
        ],
        ids=["recreated-and-protected", "renamed", "dropped"],
    )
    async def test_a_revision_may_replace_rename_or_drop_a_protected_table(
        self, books: MigratedSchema, revisions: tuple[str, ...]
    ) -> None:
        for number, upgrade in enumerate(revisions, start=1):
            books.add_scripted_revision(f"r{number}", upgrade)
        books.add_revision("later", "SELECT 1 / 0")
        target = f"r{len(revisions)}"

        await asyncio.to_thread(command.upgrade, books.config, target)

        assert await books.applied() == target

    async def test_a_downgrade_that_weakens_a_policy_is_refused(
        self, books: MigratedSchema
    ) -> None:
        downgrade = "\n".join(f"op.execute({statement!r})" for statement in _OPEN_SELECT)
        books.add_scripted_revision("r1", "pass", downgrade)
        await asyncio.to_thread(command.upgrade, books.config, "head")

        with pytest.raises(ConfigError, match="table.policies invoices"):
            await asyncio.to_thread(command.downgrade, books.config, "-1")

        assert await books.applied() == "r1"

    async def test_each_revision_answers_for_the_protection_it_changes(
        self, books: MigratedSchema
    ) -> None:
        books.add_scripted_revision("r1", _REPROTECT)
        books.add_revision(
            "r2", outside=("CREATE INDEX CONCURRENTLY status_ix ON {s}.invoices (status)",)
        )
        books.add_revision("r3", *_OPEN_SELECT)

        with pytest.raises(ConfigError, match="r3 .*table.policies invoices"):
            await asyncio.to_thread(command.upgrade, books.config, "head")

        assert await books.applied() == "r2"

    @pytest.mark.parametrize(
        ("columns", "scope", "refusal"),
        [
            ("company text NOT NULL", {}, "already has policies"),
            ("company text NOT NULL", {"col": "tenant"}, "scope column tenant does not exist"),
            ("company text NOT NULL", {"boundary": False}, "exactly one boundary scope, got 0"),
            ("company text", {}, "boundary column company .* must be NOT NULL"),
            ("company char(4) NOT NULL", {}, "may not be char"),
            ("company text NOT NULL, code int UNIQUE", {}, "lacks the boundary column"),
        ],
        ids=["policies", "no-column", "no-boundary", "nullable", "char", "unique-index"],
    )
    async def test_a_table_that_cannot_be_protected_is_refused(
        self,
        books: MigratedSchema,
        columns: str,
        scope: Mapping[str, object],
        refusal: str,
    ) -> None:
        document = {"col": "company", "scope": "company", "on": "both", "boundary": True} | scope
        body = [f"op.execute('CREATE TABLE {{s}}.extra ({columns})')"]
        if "already" in refusal:
            body.append("op.execute('CREATE POLICY mine ON {s}.extra USING (true)')")
        body.append(f"op.protect_scoped_table('extra', [{document!r}], ['SELECT'])")
        books.add_scripted_revision("r1", "\n".join(body))

        with pytest.raises(DBAPIError, match=refusal):
            await asyncio.to_thread(command.upgrade, books.config, "head")


class TestModelChanges:
    async def test_check_reports_a_column_that_became_a_scope_and_autogenerate_protects_it(
        self, migrate: Migrate, config_of: ConfigOf
    ) -> None:
        books = await migrate(TICKETS_PLAIN)
        config = config_of(books, TICKETS_TEAM)

        with pytest.raises(ConfigError, match="table tickets, check table.policies"):
            await asyncio.to_thread(config.attributes["loom.store_schema"].check, config)
        revision = await Generated(books, config).generate_next()

        assert revision.operations("upgrade") == [
            "unprotect_scoped_table",
            "protect_scoped_table",
        ]

    async def test_a_dropped_scope_column_is_migrated_by_the_generated_revision(
        self, migrate: Migrate, config_of: ConfigOf
    ) -> None:
        books = await migrate(TICKETS_TEAM)
        config = config_of(books, TICKETS_COMPANY)

        await asyncio.to_thread(command.revision, config, "no team", autogenerate=True)
        await asyncio.to_thread(command.upgrade, config, "head")

        await asyncio.to_thread(config.attributes["loom.store_schema"].check, config)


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

    @pytest.mark.parametrize(
        "leftover",
        ["SELECT 1", "CREATE VIEW {s}.invoices AS SELECT 1 AS id"],
        ids=["nothing", "a-view-of-its-name"],
    )
    async def test_verify_reports_an_absent_scoped_table(
        self, books: MigratedSchema, leftover: str
    ) -> None:
        database = books.reviewed.database
        await database.superuser_user.execute(
            f"DROP TABLE {database.schema}.invoices", leftover.format(s=database.schema)
        )

        report = await books.reviewed.application.verify(database.superuser)

        assert ("invoices", "table.missing") in {(f.table, f.check) for f in report.findings}

    async def test_the_application_refuses_to_start_without_a_policy(
        self, books: MigratedSchema, serve: Serve
    ) -> None:
        database = books.reviewed.database
        await database.superuser_user.execute(
            f"DROP POLICY loom_update ON {database.schema}.invoices"
        )

        with pytest.raises(ConfigError, match="table.policies invoices"):
            await serve()


class TestEncryptedColumns:
    async def test_the_generated_revision_holds_a_binary_column_and_check_is_clean(
        self, migrate: Migrate, config_of: ConfigOf
    ) -> None:
        books = await migrate(APP, SEALED_PAYOUTS)
        generated = Generated(books, config_of(books, APP, SEALED_PAYOUTS))
        source = generated.path.read_text()
        column_type = await books.reviewed.database.superuser_user.scalar(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_schema = :schema AND table_name = 'payouts' AND column_name = 'iban'",
            schema=books.reviewed.database.schema,
        )

        assert "sa.LargeBinary()" in source
        assert "EncryptedText" not in source
        assert column_type == "bytea"
        await generated.check()
