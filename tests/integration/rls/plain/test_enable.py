"""Row-level security enabled, by a generated revision, on tables that already hold rows."""

from __future__ import annotations

import pytest
from sqlalchemy.exc import DBAPIError

from tests.integration.rls.conftest import MigratedSchema
from tests.integration.rls.plain.conftest import (
    APP,
    DRAFTS,
    LINKED_DRAFTS,
    TICKETS_COMPANY,
    TICKETS_OPEN,
    TICKETS_PLAIN,
    TICKETS_TEAM,
    AgentOf,
    Autogenerate,
    Migrate,
)

pytestmark = pytest.mark.integration

_ADDED = "sa.Column('company', sa.Text(), autoincrement=False, nullable=False))"
_BACKFILLED = """sa.Column('company', sa.Text(), autoincrement=False, nullable=True))
    op.execute("UPDATE tickets SET company = CASE WHEN id < 3 THEN 'acme' ELSE 'globex' END")
    op.alter_column('tickets', 'company', nullable=False)
    op.drop_constraint('tickets_pkey', 'tickets', type_='primary')
    op.create_primary_key('tickets_pkey', 'tickets', ['company', 'id'])"""
_OPEN_TICKETS = "INSERT INTO {s}.tickets (id) VALUES (1), (2), (3)"


@pytest.fixture
async def open_tickets(migrate: Migrate) -> MigratedSchema:
    """The accounting schema with tickets that belong to no company yet, three of them."""
    books = await migrate(APP, TICKETS_OPEN)
    database = books.reviewed.database
    await database.superuser_user.execute(_OPEN_TICKETS.format(s=database.schema))
    return books


class TestEnablingOnRows:
    @pytest.mark.parametrize(
        "statement",
        [
            "SELECT id FROM tickets",
            "UPDATE tickets SET id = id RETURNING id",
            "DELETE FROM tickets RETURNING id",
        ],
        ids=["read", "update", "delete"],
    )
    async def test_the_old_rows_of_another_company_stay_out_of_reach(
        self,
        open_tickets: MigratedSchema,
        autogenerate: Autogenerate,
        agent_of: AgentOf,
        statement: str,
    ) -> None:
        revision = await autogenerate(open_tickets, APP, TICKETS_COMPANY)
        assert revision.operations("upgrade") == ["add_column", "protect_scoped_table"]
        revision.edit(_ADDED, _BACKFILLED)

        await revision.upgrade()
        await revision.check()

        assert await agent_of(open_tickets)(statement, {"company": "acme"}) == {1, 2}
        assert (await revision.generate_next()).operations("upgrade") == ["pass"]

    async def test_a_forgotten_backfill_leaves_the_table_as_it_was(
        self, open_tickets: MigratedSchema, autogenerate: Autogenerate
    ) -> None:
        database = open_tickets.reviewed.database
        before = await open_tickets.applied()
        revision = await autogenerate(open_tickets, APP, TICKETS_COMPANY)

        with pytest.raises(DBAPIError, match="company.*contains null values"):
            await revision.upgrade()

        assert await open_tickets.applied() == before
        assert await database.read_user.scalars("SELECT * FROM tickets ORDER BY id") == (1, 2, 3)

    @pytest.mark.parametrize(
        ("before", "after", "rows", "table", "visible", "downgrade"),
        [
            (
                (TICKETS_PLAIN,),
                (TICKETS_TEAM,),
                "INSERT INTO {s}.tickets (company, team, id) VALUES "
                "('acme', 'sales', 1), ('globex', 'sales', 2)",
                "tickets",
                (),
                ["unprotect_scoped_table", "raise"],
            ),
            (
                (APP, DRAFTS),
                (APP, LINKED_DRAFTS),
                "INSERT INTO {s}.drafts (company, id) VALUES ('acme', 101), ('globex', 201)",
                "drafts",
                (),
                ["drop_constraint"],
            ),
            (
                (APP, TICKETS_COMPANY),
                (APP, TICKETS_OPEN),
                "INSERT INTO {s}.tickets (company, id) VALUES ('acme', 1), ('globex', 2)",
                "tickets",
                (1, 2),
                ["add_column", "raise"],
            ),
        ],
        ids=["column-becomes-a-scope", "foreign-key-added", "stops-being-scoped"],
    )
    async def test_the_generated_revision_works_unedited(
        self,
        migrate: Migrate,
        autogenerate: Autogenerate,
        before: tuple[str, ...],
        after: tuple[str, ...],
        rows: str,
        table: str,
        visible: tuple[int, ...],
        downgrade: list[str],
    ) -> None:
        books = await migrate(*before)
        database = books.reviewed.database
        await database.superuser_user.execute(rows.format(s=database.schema))
        revision = await autogenerate(books, *after)
        assert revision.operations("downgrade") == downgrade

        await revision.upgrade()
        await revision.check()

        assert await database.read_user.scalars(f"SELECT id FROM {table} ORDER BY id") == visible
        assert (await revision.generate_next()).operations("upgrade") == ["pass"]

    @pytest.mark.parametrize(
        "row", ["('acme', 999)", "('globex', 101)"], ids=["no-invoice", "another-company"]
    )
    async def test_a_row_that_breaks_the_new_foreign_key_still_fails(
        self, migrate: Migrate, autogenerate: Autogenerate, row: str
    ) -> None:
        books = await migrate(APP, DRAFTS)
        database = books.reviewed.database
        await database.superuser_user.execute(
            f"INSERT INTO {database.schema}.drafts (company, id) VALUES {row}"
        )
        revision = await autogenerate(books, APP, LINKED_DRAFTS)

        with pytest.raises(DBAPIError, match="violates foreign key constraint"):
            await revision.upgrade()
