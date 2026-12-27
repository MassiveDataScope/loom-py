"""Fixtures of the recipe tests."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text

from loom.composition import Application, Project, create_app
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing.lambda_http import LambdaTestClient
from tests.docs.examples.sealed_invoices import Invoice

_EXAMPLES = Path(__file__).parent
_FORMER_KEY = 'stores: {settings: {encryption: {current_key_id: "2026"}}}\n'
_INVOICES = (
    {"number": "F-1", "iban": "ES9121000418450200051332"},
    {"number": "F-2", "iban": "DE89370400440532013000", "notes": "paid"},
    {"number": "F-3", "iban": "FR1420041010050500013M02606"},
)
_KEY_IDS = text(
    "SELECT substr(iban, 3, 4) FROM invoices "
    "UNION SELECT substr(notes, 3, 4) FROM invoices WHERE notes IS NOT NULL"
)


@pytest.fixture(autouse=True)
def loom_test_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run every test in the ``test`` environment instead of ``production``."""
    monkeypatch.setenv("LOOM_ENV", "test")


@dataclass(frozen=True)
class SealedShop:
    """The ``api`` service of the guide's configuration files, on SQLite."""

    overrides: tuple[str, ...] = ()

    @property
    def config_files(self) -> tuple[str, ...]:
        """The configuration files the service starts from, last one winning."""
        files = ("sealed_invoices.yaml", "sealed_invoices_local.yaml")
        return (*(str(_EXAMPLES / name) for name in files), *self.overrides)

    @asynccontextmanager
    async def running(self) -> AsyncIterator[Application]:
        """The composed and started application."""
        project = Project.load(*self.config_files, service="api")
        async with project.compose(LambdaRuntime(service="api")).running() as app:
            yield app

    def get(self, path: str) -> tuple[int, dict[str, Any]]:
        """The status and body the Lambda handler of the service answers *path* with."""
        handler = create_app(*self.config_files, runtime=LambdaRuntime(service="api"))
        try:
            with LambdaTestClient(handler) as client:
                response = client.get(path)
        finally:
            handler.close()
        return response.status_code, response.json()

    async def key_ids(self) -> list[bytes]:
        """The key ids the stored values are sealed under."""
        async with self.running() as app:
            manager = app.kernel.container.resolve(SessionManager)
            async with manager.engine.connect() as connection:
                return list(await connection.scalars(_KEY_IDS))


@pytest.fixture
async def former_key_shop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SealedShop:
    """Invoices sealed under the 2026 key, in an application that now seals under 2027."""
    monkeypatch.chdir(tmp_path)
    former = tmp_path / "former_key.yaml"
    former.write_text(_FORMER_KEY)
    async with SealedShop(overrides=(str(former),)).running() as app:
        for row in _INVOICES:
            await app.repositories[Invoice].create(row)
    return SealedShop()
