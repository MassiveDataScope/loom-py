from __future__ import annotations

import os
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from loom.core.config import ConfigError
from loom.testing import ScopedPostgres, TestApp
from tests.docs.examples.test_billing import BILLING
from tests.integration.fake_repo.product.category.model import Category

_LEFTOVERS = (
    "SELECT datname FROM pg_database WHERE starts_with(datname, :name) "
    "UNION ALL SELECT rolname FROM pg_roles WHERE starts_with(rolname, :name)"
)


@pytest.mark.integration
class TestScopedPostgres:
    async def test_a_failed_test_leaves_no_database_or_role(self, tmp_path: Path) -> None:
        admin_url = os.environ["LOOM_PG_IT_URI"]
        name = ""

        with pytest.raises(LookupError):
            async with ScopedPostgres(admin_url).running(BILLING, tmp_path) as app:
                name = app.config.document()["stores"]["default"]["schema"]["name"]
                raise LookupError("from the test")

        engine = create_async_engine(admin_url)
        async with engine.connect() as connection:
            left = (await connection.execute(text(_LEFTOVERS), {"name": name})).all()
        await engine.dispose()
        assert (name.startswith("loom_test_"), left) == (True, [])


class TestUnscopedApplication:
    async def test_it_is_refused_before_connecting(self, tmp_path: Path) -> None:
        nowhere = ScopedPostgres("postgresql+asyncpg://nobody@localhost:1/none")

        with pytest.raises(ConfigError, match="ScopedPostgres runs need scoped or audited"):
            async with nowhere.running(TestApp(Category), tmp_path):
                pass
