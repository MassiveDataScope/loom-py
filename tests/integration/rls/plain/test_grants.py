"""Grants on unscoped tables follow the model, without a guard."""

from __future__ import annotations

import asyncio

import pytest
from alembic import command
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.testing import make
from tests.integration.rls.apps import fees_append_only, fees_closed, fees_editable
from tests.integration.rls.conftest import MigratedSchema, UserConnection
from tests.integration.rls.plain.conftest import (
    APP,
    TICKETS_COMPANY,
    TICKETS_OPEN,
    Autogenerate,
    Migrate,
)

pytestmark = pytest.mark.integration

_FEES = (APP, fees_editable.__name__)
_ADD_FEE = "INSERT INTO fees (amount) VALUES (1)"
_HOLDERS = (
    "SELECT DISTINCT a.grantee::regrole::text FROM pg_class c CROSS JOIN LATERAL ("
    "SELECT (aclexplode(c.relacl)).grantee UNION ALL SELECT (aclexplode(t.attacl)).grantee "
    "FROM pg_attribute t WHERE t.attrelid = c.oid) a "
    "WHERE c.oid = to_regclass(:name) ORDER BY 1"
)


class TestModelPrivileges:
    async def test_a_removed_privilege_is_revoked(
        self, migrate: Migrate, autogenerate: Autogenerate
    ) -> None:
        books = await migrate(*_FEES)
        database = books.reviewed.database
        revision = await autogenerate(books, APP, fees_append_only.__name__)
        assert revision.operations("upgrade") == ["grant_table"]
        application = revision.config.attributes["loom.store_schema"]
        report = await application.verify(database.superuser)
        assert [(f.table, f.check) for f in report.findings] == [("fees", "global.privileges")]

        await revision.upgrade()
        await revision.check()

        await database.write_user.execute(_ADD_FEE)
        with pytest.raises(DBAPIError, match="permission denied for table fees"):
            await database.write_user.execute("UPDATE fees SET amount = 2")
        assert (await revision.generate_next()).operations("upgrade") == ["pass"]

    async def test_a_model_without_privileges_leaves_the_groups_nothing(
        self, migrate: Migrate, autogenerate: Autogenerate
    ) -> None:
        books = await migrate(*_FEES)
        database = books.reviewed.database
        revision = await autogenerate(books, APP, fees_closed.__name__)
        assert revision.operations("upgrade") == ["grant_table"]

        await revision.upgrade()
        await revision.check()

        with pytest.raises(DBAPIError, match="permission denied for table fees"):
            await database.read_user.execute("SELECT * FROM fees")
        with pytest.raises(DBAPIError, match="permission denied for table fees"):
            await database.write_user.execute(_ADD_FEE)
        with pytest.raises(DBAPIError, match="permission denied for sequence"):
            await database.write_user.execute("SELECT nextval('fees_id_seq')")
        assert (await revision.generate_next()).operations("upgrade") == ["pass"]


class TestHandGrants:
    async def test_a_table_that_stops_being_scoped_keeps_none(
        self, migrate: Migrate, autogenerate: Autogenerate, created_roles: set[str]
    ) -> None:
        books = await migrate(APP, TICKETS_COMPANY)
        database = books.reviewed.database
        s = database.schema
        reporting, analyst = f"{s}_reporting", f"{s}_analyst"
        created_roles.update({reporting, analyst})
        await database.superuser_user.execute(
            f"CREATE ROLE {reporting} LOGIN PASSWORD 'pw'",
            f"CREATE ROLE {analyst} NOLOGIN",
            f"GRANT USAGE ON SCHEMA {s} TO {reporting}, {analyst}",
            f"GRANT SELECT ON {s}.tickets TO {reporting} WITH GRANT OPTION",
            f"SET ROLE {reporting}",
            f"GRANT SELECT ON {s}.tickets TO PUBLIC",
            "RESET ROLE",
            f"GRANT SELECT (id) ON {s}.tickets TO {analyst}",
        )
        revision = await autogenerate(books, APP, TICKETS_OPEN)

        await revision.upgrade()
        await revision.check()

        with pytest.raises(DBAPIError, match="permission denied for table tickets"):
            await make(UserConnection, url=database.as_user(reporting, "pw")).execute(
                f"SELECT id FROM {s}.tickets"
            )
        holders = await database.superuser_user.scalars(_HOLDERS, name=f"{s}.tickets")
        assert holders == (f"{s}_owner", f"{s}_readers")

    async def test_a_migration_that_widens_a_group_is_refused(self, books: MigratedSchema) -> None:
        database = books.reviewed.database
        before = await books.applied()
        books.add_revision("r1", "GRANT UPDATE ON {s}.tax_rates TO {s}_writers")

        with pytest.raises(ConfigError, match="table tax_rates, check global.privileges"):
            await asyncio.to_thread(command.upgrade, books.config, "head")

        assert await books.applied() == before
        with pytest.raises(DBAPIError, match="permission denied"):
            await database.write_user.execute("UPDATE tax_rates SET percent = 0")

    async def test_another_role_keeps_its_grant_on_a_table_never_scoped(
        self, books: MigratedSchema, created_roles: set[str]
    ) -> None:
        database = books.reviewed.database
        s = database.schema
        reporting = f"{s}_reporting"
        created_roles.add(reporting)
        await database.superuser_user.execute(
            f"CREATE ROLE {reporting} NOLOGIN", f"GRANT SELECT ON {s}.tax_rates TO {reporting}"
        )
        books.add_revision("r1")

        await asyncio.to_thread(command.upgrade, books.config, "head")

        assert await books.applied() == "r1"
        assert await database.superuser_user.scalar(
            "SELECT has_table_privilege(:role, :name, 'SELECT')",
            role=reporting,
            name=f"{s}.tax_rates",
        )
