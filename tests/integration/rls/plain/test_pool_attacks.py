"""One API process, one write user and one pool serving every company.

Every request goes through the application's session path: the plugin's scoped
session provider and its pool reset.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from tests.integration.rls.apps.accounting import Invoice
from tests.integration.rls.conftest import MigratedSchema
from tests.integration.rls.plain.conftest import Api, Serve
from tests.integration.rls.test_two_stores import BACKEND_PID, _active

pytestmark = pytest.mark.integration

_COMPANIES = text("SELECT company || ':' || id FROM invoices ORDER BY 1")
_SEEN_BY = {"acme": ["acme:101"], "globex": ["globex:201"]}


async def _completes(api: Api) -> None:
    async with api.store.unit_of_work():
        await _active(api.store).execute(_COMPANIES)


async def _fails(api: Api) -> None:
    with pytest.raises(DBAPIError, match="division by zero"):
        async with api.store.unit_of_work():
            await _active(api.store).execute(text("SELECT 1 / 0"))


async def _is_cancelled(api: Api) -> None:
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05), api.store.unit_of_work():
            await _active(api.store).execute(_COMPANIES)
            await asyncio.sleep(10)


async def _observed(api: Api) -> tuple[int, list[str]]:
    async with api.store.unit_of_work():
        session = _active(api.store)
        pid = (await session.execute(BACKEND_PID)).scalar_one()
        return pid, list((await session.execute(_COMPANIES)).scalars())


def _invoice(company: str) -> Invoice:
    return Invoice(
        company=company,
        subsidiary="north",
        department="sales",
        status="open",
        total=1,
        iban="ES9",
    )


class TestSharedPool:
    @pytest.mark.parametrize(
        "ending", [_completes, _fails, _is_cancelled], ids=["success", "error", "cancellation"]
    )
    async def test_the_next_company_on_the_connection_sees_nothing_of_the_last(
        self, serve: Serve, ending: Any
    ) -> None:
        api = await serve(pool_size=1)
        first = await api.request("acme", lambda: _observed(api))
        await api.request("acme", lambda: ending(api))

        second = await api.request("globex", lambda: _observed(api))

        assert (first, second) == (
            (first[0], _SEEN_BY["acme"]),
            (first[0], _SEEN_BY["globex"]),
        )

    async def test_interleaved_requests_see_and_write_only_their_own_company(
        self, serve: Serve, books: MigratedSchema
    ) -> None:
        api = await serve(pool_size=2)
        in_flight = asyncio.Barrier(2)

        async def handled(company: str) -> set[str]:
            async with api.store.unit_of_work():
                session = _active(api.store)
                before = set((await session.execute(_COMPANIES)).scalars())
                await in_flight.wait()
                await api.invoices.create(_invoice(company))
                await in_flight.wait()
                after = set((await session.execute(_COMPANIES)).scalars())
            return {row.partition(":")[0] for row in before | after}

        companies = ["acme", "globex"] * 4

        seen = await asyncio.gather(
            *(api.request(company, lambda c=company: handled(c)) for company in companies)
        )

        database = books.reviewed.database
        written = await database.superuser_user.scalars(
            f"SELECT company || ':' || count(*) FROM {database.schema}.invoices "
            "WHERE iban = 'ES9' GROUP BY company ORDER BY 1"
        )
        assert seen == [{company} for company in companies]
        assert written == ("acme:4", "globex:4")

    @pytest.mark.parametrize("company", [None, ""], ids=["anonymous", "no-company"])
    async def test_a_request_without_a_company_reads_nothing_and_inserts_nothing(
        self, serve: Serve, company: str | None
    ) -> None:
        api = await serve(pool_size=1)

        async def read() -> list[str]:
            return (await _observed(api))[1]

        seen = await api.request(company, read)

        with pytest.raises(DBAPIError, match="row-level security"):
            await api.request(company, lambda: api.invoices.create(_invoice("acme")))
        assert seen == []

    @pytest.mark.parametrize(
        ("attack", "outcome"),
        [
            (lambda api: api.invoices.get_by_id(("globex", 201)), None),
            (lambda api: api.invoices.update(("globex", 201), {"status": "void"}), None),
            (lambda api: api.invoices.delete(("globex", 201)), False),
        ],
        ids=["get", "update", "delete"],
    )
    async def test_the_primary_key_of_another_company_s_row_reaches_nothing(
        self, serve: Serve, books: MigratedSchema, attack: Any, outcome: object
    ) -> None:
        api = await serve()

        reached = await api.request("acme", lambda: attack(api))

        database = books.reviewed.database
        kept = await database.superuser_user.scalar(
            f"SELECT status FROM {database.schema}.invoices WHERE id = 201"
        )
        assert (reached, kept) == (outcome, "open")

    @pytest.mark.parametrize(
        "statement",
        [
            "INSERT INTO invoices VALUES ('globex', 'north', 'sales', 9, 'open', 1, 'ES9')",
            "UPDATE invoices SET company = 'globex' WHERE id = 101",
        ],
        ids=["insert-for-another", "move-to-another"],
    )
    async def test_a_row_is_neither_created_for_nor_moved_to_another_company(
        self, serve: Serve, statement: str
    ) -> None:
        api = await serve()

        async def attempt() -> None:
            async with api.store.unit_of_work():
                await _active(api.store).execute(text(statement))

        with pytest.raises(DBAPIError, match="row-level security"):
            await api.request("acme", attempt)
