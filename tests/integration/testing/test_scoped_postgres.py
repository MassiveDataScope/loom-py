from __future__ import annotations

import secrets
from pathlib import Path

import pytest
from asyncpg.exceptions import InsufficientPrivilegeError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigError
from loom.testing import ScopedPostgres, TestApp, make
from tests.docs.examples.billing import Invoice
from tests.integration.fake_repo.product.category.model import Category

_NAMED = text(
    "SELECT datname FROM pg_database WHERE starts_with(datname, :prefix) "
    "UNION ALL SELECT rolname FROM pg_roles WHERE starts_with(rolname, :prefix) OR rolname = :role"
)


class TestScopedPostgres:
    @pytest.mark.integration
    async def test_a_failed_test_leaves_no_database_or_role(
        self, admin_url: str, admin: AsyncConnection, tmp_path: Path
    ) -> None:
        reader = f"reader_{secrets.token_hex(4)}"
        prefix = ""

        with pytest.raises(LookupError):
            async with make(ScopedPostgres, admin_url=admin_url).running(
                self._read_by(reader), tmp_path
            ) as app:
                prefix = app.config.document()["stores"]["default"]["schema"]["name"]
                raise LookupError("from the test")

        left = (await admin.execute(_NAMED, {"prefix": prefix, "role": reader})).all()
        assert (prefix[:10], left) == ("loom_test_", [])

    @pytest.mark.integration
    async def test_a_role_of_others_is_refused_and_kept(
        self, admin_url: str, admin: AsyncConnection, foreign_role: str, tmp_path: Path
    ) -> None:
        with pytest.raises(InsufficientPrivilegeError, match=foreign_role):
            async with make(ScopedPostgres, admin_url=admin_url).running(
                self._read_by(foreign_role), tmp_path
            ):
                pass

        kept = (await admin.execute(_NAMED, {"prefix": foreign_role, "role": foreign_role})).all()
        assert kept == [(foreign_role,)]

    @pytest.mark.integration
    async def test_the_credentials_of_the_store_are_not_used(
        self, admin_url: str, tmp_path: Path
    ) -> None:
        superuser = TestApp(Invoice).with_store_config(
            username="postgres", password="loom", schema={"scopes": {"tenant": "identity.tenant"}}
        )

        async with make(ScopedPostgres, admin_url=admin_url).running(superuser, tmp_path) as app:
            assert app.is_open

    async def test_an_app_without_scoped_tables_is_refused_before_connecting(
        self, tmp_path: Path
    ) -> None:
        nowhere = make(ScopedPostgres, admin_url="postgresql+asyncpg://nobody@localhost:1/none")

        with pytest.raises(ConfigError, match="ScopedPostgres runs need scoped or audited"):
            async with nowhere.running(TestApp(Category), tmp_path):
                pass

    @pytest.mark.parametrize("target", ["database", "dsn", "host", "port", "service"])
    async def test_a_store_that_connects_elsewhere_is_refused_before_connecting(
        self, target: str, tmp_path: Path
    ) -> None:
        nowhere = make(ScopedPostgres, admin_url="postgresql+asyncpg://nobody@localhost:1/none")
        elsewhere = TestApp(Invoice).with_store_config(
            connect_args={target: "existing"}, schema={"scopes": {"tenant": "identity.tenant"}}
        )

        with pytest.raises(ConfigError, match=f"connect_args: {target} would connect outside"):
            async with nowhere.running(elsewhere, tmp_path):
                pass

    def _read_by(self, reader: str) -> TestApp:
        return TestApp(Invoice).with_store_config(
            schema={"scopes": {"tenant": "identity.tenant"}, "audit": {"reader": reader}}
        )
