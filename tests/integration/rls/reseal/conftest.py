"""An application over sealed, row-scoped invoices, restarted with a new current key."""

from __future__ import annotations

import base64
import secrets
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, cast

import pytest

from loom.core.identity import Identity, IdentityContext
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from tests.docs.examples.sealed_invoices import InvoiceRepository
from tests.helpers.composition import Serving, composition_project, store_context
from tests.integration.rls.apps import sealed_invoices
from tests.integration.rls.conftest import (
    BootstrapFactory,
    ScopedDatabase,
    application_for,
    store_section,
)

ACME = Identity(subject="ana", attributes={"tenant": "acme"})
GLOBEX = Identity(subject="bob", attributes={"tenant": "globex"})
_KEYS = {
    "k1": base64.b64encode(bytes(range(32))).decode(),
    "k2": base64.b64encode(bytes(range(32, 64))).decode(),
}
_ROWS = (
    (ACME, {"series": "A", "number": 1, "iban": "ES9121000418450200051332", "notes": "paid"}),
    (ACME, {"series": "A", "number": 2, "iban": "ES9121000418450200051332"}),
    (ACME, {"series": "B", "number": 1, "iban": "ES9121000418450200051332"}),
    (GLOBEX, {"series": "A", "number": 1, "iban": "DE89370400440532013000"}),
    (GLOBEX, {"series": "B", "number": 1, "iban": "DE89370400440532013000"}),
)
_SEALED = (
    "SELECT concat_ws(' ', tenant_id, series, number, "
    "convert_from(substring(iban from 3 for get_byte(iban, 1)), 'UTF8'), "
    "convert_from(substring(notes from 3 for get_byte(notes, 1)), 'UTF8')) "
    "FROM {s}.invoices ORDER BY tenant_id, series, number"
)


@dataclass(frozen=True)
class Books:
    """A running application over the sealed invoices of two tenants."""

    database: ScopedDatabase
    invoices: SQLAlchemyRepository[sealed_invoices.Invoice, tuple[str, str, int]]

    async def reseal_as(self, identity: Identity | None) -> None:
        """Run the recipe of the guide as *identity*, one row per batch."""
        recipe = InvoiceRepository(
            self.invoices.session_manager,
            sealed_invoices.Invoice,
            cursor_codec=self.invoices.cursor_codec,
        )
        with IdentityContext.as_transport_caller(identity):
            await recipe.reseal(batch_size=1)

    async def sealed(self) -> tuple[str, ...]:
        """Each row's key with the key id of each of its sealed values."""
        query = _SEALED.format(s=self.database.schema)
        return await self.database.superuser_user.scalars(query)


class OpenBooks(Protocol):
    def __call__(
        self, current_key_id: str, key_ids: tuple[str, ...]
    ) -> AbstractAsyncContextManager[Books]: ...


@pytest.fixture
async def open_books(scoped_database: BootstrapFactory, tmp_path: Path) -> OpenBooks:
    """Start an application on one database, holding the keys *key_ids*."""
    schema = f"si{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    await application_for(sealed_invoices, database, tmp_path, schema=schema).create_tables(
        database.migrator
    )

    @asynccontextmanager
    async def opened(current_key_id: str, key_ids: tuple[str, ...]) -> AsyncIterator[Books]:
        keys = {key_id: f"${{secrets:field_{key_id}}}" for key_id in key_ids}
        context = store_context(
            stores={
                "default": store_section(database, sealed_invoices.SCOPE_BINDINGS),
                "settings": {
                    "cursors": {"signing": "ephemeral"},
                    "encryption": {"current_key_id": current_key_id, "keys": keys},
                },
            },
            secrets={f"field_{key_id}": {"value": _KEYS[key_id]} for key_id in key_ids},
        )
        application = composition_project(context).compose(Serving(sealed_invoices.Invoice))
        async with application.running() as running:
            repository = running.repositories[sealed_invoices.Invoice]
            yield Books(database, cast(SQLAlchemyRepository, repository))

    return opened


@pytest.fixture
async def rekeyed_books(open_books: OpenBooks) -> AsyncIterator[Books]:
    """Two tenants' invoices sealed under ``k1``, in an application that now seals under ``k2``."""
    async with open_books("k1", ("k1",)) as before:
        for identity, row in _ROWS:
            with IdentityContext.as_transport_caller(identity):
                await before.invoices.create({"tenant_id": identity.attributes["tenant"], **row})
    async with open_books("k2", ("k1", "k2")) as after:
        yield after
