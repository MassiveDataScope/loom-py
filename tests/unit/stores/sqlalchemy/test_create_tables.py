"""``StoreSchema.create_tables`` on a dialect other than Postgres."""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.exc import DBAPIError

from loom.stores.sqlalchemy.alembic import StoreSchema


class TestCreateTablesOnSqlite:
    async def test_a_guarded_store_is_not_created_without_its_guard(
        self, guarded_audit_only: StoreSchema, tmp_path: Path
    ) -> None:
        path = tmp_path / "receipts.db"

        with pytest.raises(DBAPIError):
            await guarded_audit_only.create_tables(f"sqlite+aiosqlite:///{path}")

        assert inspect(create_engine(f"sqlite:///{path}")).get_table_names() == []
