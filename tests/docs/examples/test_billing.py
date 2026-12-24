"""Check on Postgres that a tenant reads and writes only its own invoices."""

import os
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy.exc import ProgrammingError

from loom.composition import Application
from loom.core.identity import Identity, IdentityContext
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
    postgres = ScopedPostgres(os.environ["LOOM_PG_IT_URI"])
    async with postgres.running(BILLING, tmp_path) as app:
        yield app


@pytest.mark.integration
class TestInvoiceIsolation:
    async def test_a_tenant_reads_only_its_own_invoices(self, app: Application) -> None:
        invoker = app.kernel.container.resolve(ApplicationInvoker)

        with IdentityContext.as_transport_caller(ACME):
            await invoker.invoke(IssueInvoiceUseCase, payload={"total": 10})
            seen_by_acme = await app.repositories[Invoice].count()
        with IdentityContext.as_transport_caller(GLOBEX):
            seen_by_globex = await app.repositories[Invoice].count()

        assert (seen_by_acme, seen_by_globex) == (1, 0)

    async def test_a_tenant_cannot_write_for_another(self, app: Application) -> None:
        with (
            IdentityContext.as_transport_caller(GLOBEX),
            pytest.raises(ProgrammingError, match="row-level security"),
        ):
            await app.repositories[Invoice].create({"tenant_id": "acme", "total": 10})
