"""The loose entry points of this round are gone, with no alias."""

from __future__ import annotations

import importlib

import pytest


class TestRemovedEntryPoints:
    @pytest.mark.parametrize(
        "module",
        ["loom.stores.sqlalchemy.rls.schema", "loom.stores.sqlalchemy.rls.audit"],
    )
    def test_the_removed_module_is_gone(self, module: str) -> None:
        with pytest.raises(ModuleNotFoundError):
            importlib.import_module(module)

    @pytest.mark.parametrize(
        ("module", "name"),
        [
            ("loom.stores.sqlalchemy.migrations.alembic_env", "check"),
            ("loom.stores.sqlalchemy.migrations.alembic_env", "run_alembic_env"),
            ("loom.stores.sqlalchemy.migrations", "check"),
            ("loom.stores.sqlalchemy.migrations", "run_alembic_env"),
            ("loom.stores.sqlalchemy.rls", "create_schema"),
            ("loom.stores.sqlalchemy.rls", "rls_session_settings"),
            ("loom.stores.sqlalchemy.rls.provider", "rls_session_settings"),
            ("loom.stores.sqlalchemy.rls.provider", "scoped_session_settings"),
            ("loom.stores.sqlalchemy", "build_session_manager"),
            ("loom.stores.sqlalchemy.session_manager", "build_session_manager"),
            ("loom.stores.sqlalchemy.rls.integrity", "guard_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "startup_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "table_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "canonical_policies"),
            ("loom.stores.sqlalchemy.rls.integrity", "require_installed_revision"),
            ("loom.stores.sqlalchemy.rls.integrity", "catalog_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "owner_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "access_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "audit_problems"),
            ("loom.stores.sqlalchemy.rls.integrity", "audit_months_covered"),
            ("loom.stores.sqlalchemy.rls.integrity", "ensure_audit_partitions"),
            ("loom.stores.sqlalchemy.rls.integrity", "drop_expired_audit_partition"),
        ],
    )
    def test_the_removed_public_name_is_gone(self, module: str, name: str) -> None:
        assert not hasattr(importlib.import_module(module), name)
