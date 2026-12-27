"""Fixtures of the ``StoreSchema`` tests that connect to no server."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from loom.stores.sqlalchemy.alembic import StoreSchema
from tests.integration.rls.apps import audit_only


@pytest.fixture
def guarded_audit_only(tmp_path: Path) -> StoreSchema:
    """A guarded store with one audited table and no scoped one."""
    schema = {
        "mode": "external",
        "name": "receipts",
        "guard": "loom_guard_receipts",
        "roles": {"owner": "receipts_owner", "migrator": "receipts_migrator"},
        "database_users": {"receipts_rw": {"login": True, "access": "write"}},
        "groups": {"readers": "receipts_readers", "writers": "receipts_writers"},
        "version_tables": {"structure": "alembic_version", "data": "alembic_version_data"},
    }
    url = "postgresql+asyncpg://app@db.invalid/receipts"
    document = {
        "app": {"name": "receipts", "packages": [audit_only.__name__]},
        "stores": {"default": {"backend": "sqlalchemy", "url": url, "schema": schema}},
    }
    path = tmp_path / "base.yaml"
    path.write_text(yaml.safe_dump(document))
    return StoreSchema.from_config(path)
