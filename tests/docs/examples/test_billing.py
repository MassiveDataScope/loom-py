"""Check on Postgres that a tenant reads and writes only its own invoices."""

import os
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy.exc import ProgrammingError

from loom.composition import Application
from loom.core.identity import Identity, IdentityContext
from loom.core.stores.repository import PageParams
from loom.core.use_case.invoker import ApplicationInvoker
from loom.testing import ScopedPostgres, TestApp
from tests.docs.examples.billing import Invoice, IssueInvoiceUseCase

BILLING = TestApp(Invoice, IssueInvoiceUseCase).with_store_config(
    schema={"scopes": {"tenant": "identity.tenant"}}
)
ACME = Identity(subject="ana", attributes={"tenant": "acme"})
GLOBEX = Identity(subject="bob", attributes={"tenant": "globex"})


@pytest.fixture
async def app(tmp_path: Path) -> AsyncIterator[Application]:
    admin_url = os.environ.get("LOOM_PG_IT_URI")
    if not admin_url:
        pytest.skip("set LOOM_PG_IT_URI to the URL of a Postgres superuser")
    async with ScopedPostgres(admin_url).running(BILLING, tmp_path) as app:
        yield app


@pytest.mark.integration
class TestInvoiceIsolation:
    async def test_a_tenant_reads_only_its_own_invoices(self, app: Application) -> None:
        invoker = app.kernel.container.resolve(ApplicationInvoker)
        with IdentityContext.as_transport_caller(ACME):
            await invoker.invoke(IssueInvoiceUseCase, payload={"total": 10})
        with IdentityContext.as_transport_caller(GLOBEX):
            await invoker.invoke(IssueInvoiceUseCase, payload={"total": 25})

        with IdentityContext.as_transport_caller(ACME):
            page = await app.repositories[Invoice].list_paginated(PageParams())

        assert [(row.tenant_id, row.total) for row in page.items] == [("acme", 10)]

    async def test_a_tenant_cannot_write_for_another(self, app: Application) -> None:
        with (
            IdentityContext.as_transport_caller(GLOBEX),
            pytest.raises(ProgrammingError, match="row-level security"),
        ):
            await app.repositories[Invoice].create({"tenant_id": "acme", "total": 10})
