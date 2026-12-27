"""The ``read_all`` and ``write_all`` database users of a store without a guard."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import replace
from functools import partial
from operator import attrgetter

import pytest
import yaml
from alembic import command
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigContext, ConfigError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.stores.sqlalchemy.alembic import StoreSchema
from tests.integration.rls.apps import accounting
from tests.integration.rls.conftest import MigratedSchema
from tests.integration.rls.plain.conftest import (
    APP,
    DRAFTS,
    TICKETS_COMPANY,
    TICKETS_OPEN,
    AccountingConfig,
    Autogenerate,
    ConfigOf,
    Migrate,
    Provision,
)
from tests.integration.rls.test_two_stores import Store

pytestmark = pytest.mark.integration

_INVOICE = (
    "INSERT INTO invoices (company, subsidiary, department, status, total, iban) "
    "VALUES ('initech', 'north', 'sales', 'open', 1, 'ES9')"
)
_COUNT = "SELECT count(*) FROM invoices"
_DATA_REVISION = """revision = "d1"
down_revision = None
data_migration = True


def upgrade() -> None:
    from alembic import op

    op.execute("UPDATE invoices SET status = 'void'")
"""


@pytest.fixture
def declared() -> dict[str, str]:
    """The all-rows users the configuration declares, by role suffix."""
    return {"nightly": "read_all", "setup": "write_all"}


@pytest.fixture
def accounting_config(
    accounting_config: AccountingConfig, declared: Mapping[str, str]
) -> AccountingConfig:
    return partial(accounting_config, users=declared)


class TestGrants:
    async def test_read_all_reads_every_company_and_changes_nothing(
        self, books: MigratedSchema
    ) -> None:
        nightly = books.reviewed.database.read_all_user

        assert await nightly.scalar(_COUNT) == 4
        for statement in (
            _INVOICE,
            "UPDATE invoices SET status = 'void'",
            "DELETE FROM invoices",
            "TRUNCATE invoices",
        ):
            with pytest.raises(DBAPIError, match="permission denied"):
                await nightly.execute(statement)

    async def test_write_all_writes_every_company_but_not_the_structure_version(
        self, books: MigratedSchema
    ) -> None:
        setup = books.reviewed.database.write_all_user

        await setup.execute(
            "SELECT setval('invoices_id_seq', 500)",
            _INVOICE,
            "UPDATE invoices SET status = 'paid'",
            "DELETE FROM invoices WHERE id = 101",
        )

        assert await setup.scalars(
            "SELECT DISTINCT company || status FROM invoices ORDER BY 1"
        ) == (
            "acmepaid",
            "globexpaid",
            "initechpaid",
        )
        with pytest.raises(DBAPIError, match="permission denied"):
            await setup.execute("UPDATE alembic_version SET version_num = 'x'")

    async def test_one_upgrade_reaches_a_new_table_and_one_that_stops_being_scoped(
        self, migrate: Migrate, autogenerate: Autogenerate
    ) -> None:
        books = await migrate(APP, TICKETS_COMPANY)
        database = books.reviewed.database
        revision = await autogenerate(books, APP, DRAFTS, TICKETS_OPEN)

        await revision.upgrade()
        await revision.check()

        await database.write_all_user.execute(
            "INSERT INTO drafts (company) VALUES ('acme')",
            "INSERT INTO tickets DEFAULT VALUES",
        )
        for table in ("drafts", "tickets"):
            assert await database.read_all_user.scalar(f"SELECT count(*) FROM {table}") == 1

    async def test_upgrade_without_a_revision_follows_the_declaration(
        self, migrate: Migrate, config_of: ConfigOf, declared: dict[str, str]
    ) -> None:
        del declared["nightly"]
        books = await migrate()
        database = books.reviewed.database
        with pytest.raises(DBAPIError, match="permission denied"):
            await database.read_all_user.scalar(_COUNT)

        declared.update(nightly="read_all", setup="read_all")
        await asyncio.to_thread(command.upgrade, config_of(books, APP), "head")

        assert await database.read_all_user.scalar(_COUNT) == 4
        with pytest.raises(DBAPIError, match="permission denied"):
            await database.write_all_user.execute("DELETE FROM invoices")

    async def test_create_tables_grants_as_the_migration_does(
        self, provision: Provision, accounting_config: AccountingConfig
    ) -> None:
        database = await provision()
        application = StoreSchema.from_config(str(accounting_config(database)))

        await application.create_tables(database.migrator)

        await database.write_all_user.execute(_INVOICE)
        assert await database.read_all_user.scalar(_COUNT) == 1
        assert (await application.verify(database.superuser)).findings == ()


class TestReview:
    async def test_a_removed_user_that_keeps_its_grants_is_reported(
        self, books: MigratedSchema, autogenerate: Autogenerate, declared: dict[str, str]
    ) -> None:
        del declared["setup"]
        revision = await autogenerate(books, APP)

        assert revision.operations("upgrade") == ["pass"]
        with pytest.raises(ConfigError, match="table invoices, check grant.undeclared"):
            await revision.upgrade()

    async def test_verify_reports_what_differs_and_check_repairs_nothing(
        self, books: MigratedSchema
    ) -> None:
        database = books.reviewed.database
        s = database.schema
        await database.superuser_user.execute(
            f"REVOKE SELECT ON {s}.invoices FROM {s}_nightly",
            f"GRANT UPDATE (percent) ON {s}.tax_rates TO {s}_nightly",
            f"ALTER ROLE {s}_rw BYPASSRLS",
        )

        config = books.config

        with pytest.raises(ConfigError, match="check all_rows.privileges"):
            await asyncio.to_thread(books.reviewed.application.check, config)
        report = await books.reviewed.application.verify(database.superuser)

        assert {(f.table, f.check) for f in report.findings} == {
            ("tax_rates", "all_rows.privileges"),
            ("invoices", "all_rows.privileges"),
            (None, "user.bypassrls"),
        }

    @pytest.mark.parametrize(
        ("grants", "reached"),
        [
            (("GRANT {s}_writers TO {s}_nightly",), "writers"),
            (("GRANT {s}_setup TO {s}_nightly",), "setup"),
            (
                (
                    "CREATE ROLE {s}_mid",
                    "GRANT {s}_setup TO {s}_mid",
                    "GRANT {s}_mid TO {s}_nightly",
                ),
                "setup",
            ),
        ],
        ids=["group", "another-user", "through-a-role"],
    )
    async def test_an_all_rows_user_that_reaches_another_role_is_reported_once(
        self,
        books: MigratedSchema,
        config_of: ConfigOf,
        created_roles: set[str],
        grants: tuple[str, ...],
        reached: str,
    ) -> None:
        database = books.reviewed.database
        s = database.schema
        created_roles.add(f"{s}_mid")
        await database.superuser_user.execute(*(grant.format(s=s) for grant in grants))
        config = config_of(books, APP)
        checked = books.config

        with pytest.raises(ConfigError, match="check membership.all_rows"):
            await asyncio.to_thread(command.upgrade, config, "head")
        with pytest.raises(ConfigError, match="check membership.all_rows"):
            await asyncio.to_thread(books.reviewed.application.check, checked)
        report = await books.reviewed.application.verify(database.superuser)

        assert [(f.check, f.actual) for f in report.findings] == [
            ("membership.all_rows", f"{s}_nightly: ['{s}_{reached}']")
        ]


class TestRefusals:
    @pytest.mark.parametrize(
        ("user", "statement", "refusal"),
        [
            ("ro", "SELECT 1", "lacks BYPASSRLS"),
            ("ghost", "SELECT 1", "does not exist"),
            ("nightly", "REVOKE USAGE ON SCHEMA {s} FROM {s}_nightly", "lacks USAGE on the schema"),
        ],
        ids=["no-bypassrls", "no-role", "no-usage"],
    )
    async def test_a_role_that_cannot_reach_every_row_stops_the_upgrade(
        self,
        books: MigratedSchema,
        config_of: ConfigOf,
        declared: dict[str, str],
        user: str,
        statement: str,
        refusal: str,
    ) -> None:
        database = books.reviewed.database
        await database.superuser_user.execute(statement.format(s=database.schema))
        before = await books.applied()
        books.add_revision("r1")
        declared[user] = "read_all"
        config = config_of(books, APP)

        with pytest.raises(ConfigError, match=f"_{user} \\({refusal}\\)"):
            await asyncio.to_thread(command.upgrade, config, "head")

        assert await books.applied() == before

    async def test_a_data_revision_runs_as_write_all(self, books: MigratedSchema) -> None:
        database = books.reviewed.database
        books.trees.write_revision(books.trees.data, "d1", _DATA_REVISION)

        config = books.trees.config(books.trees.data, database.write_all)
        await asyncio.to_thread(command.upgrade, config, "head")

        assert await database.write_all_user.scalars("SELECT DISTINCT status FROM invoices") == (
            "void",
        )

    @pytest.mark.parametrize("login", ["read_all", "migrator", "write"])
    async def test_a_data_revision_runs_as_nobody_else(
        self, books: MigratedSchema, login: str
    ) -> None:
        books.trees.write_revision(books.trees.data, "d1", _DATA_REVISION)
        config = books.trees.config(books.trees.data, attrgetter(login)(books.reviewed.database))

        with pytest.raises(ConfigError, match='access="write_all"'):
            await asyncio.to_thread(command.upgrade, config, "head")

    async def test_a_data_revision_runs_only_inside_the_schema(self, books: MigratedSchema) -> None:
        database = books.reviewed.database
        await database.superuser_user.execute(
            f"ALTER ROLE {database.schema}_setup SET search_path = public"
        )
        books.trees.write_revision(books.trees.data, "d1", _DATA_REVISION)
        config = books.trees.config(books.trees.data, database.write_all)

        with pytest.raises(ConfigError, match=f"'{database.schema}'.*'public'.*search_path"):
            await asyncio.to_thread(command.upgrade, config, "head")

    @pytest.mark.parametrize("login", ["read_all", "write_all"])
    async def test_the_api_does_not_start_as_an_all_rows_user(
        self, books: MigratedSchema, accounting_config: AccountingConfig, login: str
    ) -> None:
        database = books.reviewed.database
        attacked = replace(database, write=attrgetter(login)(database))
        document = yaml.safe_load(accounting_config(attacked).read_text())
        store = Store.from_config(
            ConfigContext.from_dict(document), DEFAULT_STORE, accounting.Invoice, accounting.TaxRate
        )

        with pytest.raises(ConfigError, match="superuser or a bypass role"):
            await store.wiring.startup_checks()
        await store.manager.close()
