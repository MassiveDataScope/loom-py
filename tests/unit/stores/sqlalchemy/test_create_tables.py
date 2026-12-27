"""``StoreSchema.create_tables`` on a dialect other than Postgres."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

import pytest
import yaml
from sqlalchemy import create_engine, inspect
from sqlalchemy.exc import DBAPIError

from loom.stores.sqlalchemy.alembic import StoreSchema
from tests.integration.rls.apps import audit_only, shelving

_SCHEMA = {
    "mode": "external",
    "name": "app",
    "roles": {"owner": "app_owner", "migrator": "app_migrator"},
    "database_users": {"app_rw": {"login": True, "access": "write"}},
    "groups": {"readers": "app_readers", "writers": "app_writers"},
    "version_tables": {"structure": "alembic_version", "data": "alembic_version_data"},
}


class SchemaOf(Protocol):
    """The schema of a store with roles over the models of ``package``."""

    def __call__(self, package: str, **declared: str) -> StoreSchema: ...


@pytest.fixture
def schema_of(tmp_path: Path) -> SchemaOf:
    def loaded(package: str, **declared: str) -> StoreSchema:
        store = {
            "backend": "sqlalchemy",
            "url": "postgresql+asyncpg://app@db.invalid/app",
            "schema": {**_SCHEMA, **declared},
        }
        document = {"app": {"name": "app", "packages": [package]}, "stores": {"default": store}}
        path = tmp_path / "base.yaml"
        path.write_text(yaml.safe_dump(document))
        return StoreSchema.from_config(path)

    return loaded


class TestCreateTablesOnSqlite:
    async def test_a_store_without_a_guard_only_creates_them(
        self, schema_of: SchemaOf, tmp_path: Path
    ) -> None:
        path = tmp_path / "app.db"

        await schema_of(shelving.__name__).create_tables(f"sqlite+aiosqlite:///{path}")

        tables = inspect(create_engine(f"sqlite:///{path}")).get_table_names()
        assert tables == ["ledgers", "shelves", "volumes"]

    async def test_a_guarded_store_is_not_created_without_its_guard(
        self, schema_of: SchemaOf, tmp_path: Path
    ) -> None:
        path = tmp_path / "app.db"
        schema = schema_of(audit_only.__name__, guard="loom_guard_app")

        with pytest.raises(DBAPIError):
            await schema.create_tables(f"sqlite+aiosqlite:///{path}")

        assert inspect(create_engine(f"sqlite:///{path}")).get_table_names() == []
