"""The re-seal recipe of the encrypted fields guide, from its two configuration files."""

import asyncio
from typing import cast

from tests.docs.examples.conftest import SealedShop
from tests.docs.examples.sealed_invoices import Invoice, InvoiceRepository


class TestReseal:
    async def test_every_value_is_sealed_under_the_current_key(
        self, former_key_shop: SealedShop
    ) -> None:
        async with former_key_shop.running() as app:
            await cast(InvoiceRepository, app.repositories[Invoice]).reseal(batch_size=2)

        assert await former_key_shop.key_ids() == [b"2027"]

    async def test_the_service_answers_the_account_number_after_the_reseal(
        self, former_key_shop: SealedShop
    ) -> None:
        async with former_key_shop.running() as app:
            await cast(InvoiceRepository, app.repositories[Invoice]).reseal(batch_size=2)

        status, invoice = await asyncio.to_thread(former_key_shop.get, "/invoices/2")

        assert (status, invoice.get("iban")) == (200, "DE89370400440532013000")
