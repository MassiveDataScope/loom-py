"""Encrypted columns on Postgres: ``bytea`` at rest, text through the repository."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import pytest

from loom.core.errors import Conflict, InternalError
from loom.core.stores.repository.query import FilterGroup, FilterOp, FilterSpec, QuerySpec
from tests.unit.core.repository.sqlalchemy._doubles import RaisedChain

from ._doubles import FIRST_IBAN, SECOND_IBAN, Vault
from .conftest import OpenVault

pytestmark = pytest.mark.integration


class TestEncryptedColumnsOnPostgres:
    async def test_the_column_is_bytea(self, vault: Vault) -> None:
        types = await vault.rows(
            "SELECT data_type FROM information_schema.columns"
            " WHERE table_name = 'loom_it_vault_invoices' AND column_name = 'iban'"
        )

        assert types == [("bytea",)]

    async def test_the_stored_bytes_do_not_hold_the_text(self, vault: Vault) -> None:
        await vault.created()

        stored = await vault.rows("SELECT iban FROM loom_it_vault_invoices")

        assert b"ES9121000418450200051332" not in stored[0][0]

    @pytest.mark.parametrize(
        ("operation", "ibans"),
        [
            (Vault.created, [FIRST_IBAN]),
            (Vault.created_in_bulk, [FIRST_IBAN, SECOND_IBAN]),
            (Vault.updated, [SECOND_IBAN]),
            (Vault.fetched, [FIRST_IBAN]),
            (Vault.listed, [FIRST_IBAN, SECOND_IBAN]),
        ],
        ids=["create", "create_many", "update", "get", "list"],
    )
    async def test_the_repository_returns_the_text(
        self, vault: Vault, operation: Callable[[Vault], Awaitable[list[str]]], ibans: list[str]
    ) -> None:
        assert await operation(vault) == ibans

    async def test_is_null_finds_the_row_stored_without_a_value(self, vault: Vault) -> None:
        created = await vault.invoices.create({"iban": FIRST_IBAN})
        await vault.invoices.create({"iban": SECOND_IBAN, "notes": "paid"})
        missing = QuerySpec(filters=FilterGroup(filters=(FilterSpec("notes", FilterOp.IS_NULL),)))

        page = await vault.invoices.list_with_query(missing)

        assert [(row.id, row.notes) for row in page.items] == [(created.id, None)]

    async def test_loading_a_relation_returns_the_text(self, vault: Vault) -> None:
        customer = await vault.customers.create({"tax_id": "B12345678"})
        created = await vault.invoices.create({"iban": FIRST_IBAN, "customer_id": customer.id})

        loaded = await vault.invoices.get_by_id(created.id)

        assert loaded is not None
        assert loaded.customer is not None
        assert loaded.customer.tax_id == "B12345678"

    async def test_a_join_fields_projection_returns_the_text(self, vault: Vault) -> None:
        customer = await vault.customers.create({"tax_id": "B12345678"})
        created = await vault.invoices.create({"iban": FIRST_IBAN, "customer_id": customer.id})

        loaded = await vault.invoices.get_by_id(created.id, profile="with_tax_ids")

        assert loaded is not None
        assert loaded.customer_tax_ids == [{"tax_id": "B12345678"}]

    async def test_a_duplicate_on_another_column_is_an_integrity_error_without_the_text(
        self, duplicate_number: RaisedChain
    ) -> None:
        raised = (type(duplicate_number.raised), SECOND_IBAN in duplicate_number.shown)

        assert raised == (Conflict, False)


class TestKeyChangeOnPostgres:
    async def test_a_value_sealed_under_the_former_key_is_still_read(
        self, rotated_vault: Vault
    ) -> None:
        stored = await rotated_vault.invoices.list_with_query(QuerySpec())

        assert [row.iban for row in stored.items] == ["ES9121000418450200051332"]

    async def test_a_new_value_is_sealed_under_the_current_key(self, rotated_vault: Vault) -> None:
        await rotated_vault.created()

        counts = await rotated_vault.rows(
            "SELECT substring(iban from 3 for get_byte(iban, 1)) AS key_id, count(*)"
            " FROM loom_it_vault_invoices GROUP BY key_id ORDER BY key_id"
        )

        assert counts == [(b"k1", 1), (b"k2", 1)]

    async def test_a_key_no_longer_configured_is_named_and_the_value_is_not(
        self, open_vault: OpenVault
    ) -> None:
        async with open_vault() as before:
            await before.created()

        async with open_vault(current_key_id="k2", key_ids=("k2",)) as after:
            with pytest.raises(InternalError) as raised:
                await after.invoices.list_with_query(QuerySpec())

        assert str(raised.value) == (
            "cannot open loom_it_vault_invoices.iban: its key is not configured (key id 'k1')"
        )


class TestResealOnPostgres:
    async def test_no_value_remains_under_the_former_key(self, resealed_vault: Vault) -> None:
        key_ids = await resealed_vault.rows(
            "SELECT convert_from(substring(iban from 3 for get_byte(iban, 1)), 'UTF8')"
            " FROM loom_it_vault_invoices"
            " UNION SELECT convert_from(substring(notes from 3 for get_byte(notes, 1)), 'UTF8')"
            " FROM loom_it_vault_invoices WHERE notes IS NOT NULL"
        )

        assert key_ids == [("k2",)]

    async def test_the_batches_before_a_failed_one_stay_committed(
        self, rekeyed_vault: Vault
    ) -> None:
        await rekeyed_vault.made_unopenable(3)

        with pytest.raises(InternalError):
            await rekeyed_vault.resealer().reseal(batch_size=2)

        key_ids = await rekeyed_vault.rows(
            "SELECT id, convert_from(substring(iban from 3 for get_byte(iban, 1)), 'UTF8')"
            " FROM loom_it_vault_invoices ORDER BY id"
        )

        assert key_ids == [(1, "k2"), (2, "k2"), (3, "k1")]

    async def test_the_current_key_alone_reads_every_text(self, resealed_vault: Vault) -> None:
        page = await resealed_vault.invoices.list_with_query(QuerySpec())

        assert sorted((row.id, row.iban, row.notes) for row in page.items) == [
            (1, "ES9121000418450200051332", None),
            (2, "DE89370400440532013000", "paid"),
            (3, "ES9121000418450200051332", None),
        ]

    async def test_a_concurrent_change_is_not_overwritten(self, rotated_vault: Vault) -> None:
        await rotated_vault.resealed_while_changed(1, "DE89370400440532013000")

        stored = await rotated_vault.invoices.get_by_id(1)

        assert stored is not None
        assert stored.iban == "DE89370400440532013000"
