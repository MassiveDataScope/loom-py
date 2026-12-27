"""The loose entry points this change removed are gone, with no alias."""

from __future__ import annotations

import dataclasses
import importlib

import pytest

from loom.stores.sqlalchemy.rls import PartitionRun

_REMOVED_NAMES = [
    ("loom.stores.sqlalchemy", "build_session_manager"),
    ("loom.stores.sqlalchemy.session_manager", "build_session_manager"),
    ("loom.stores.sqlalchemy.migrations", "check"),
    ("loom.stores.sqlalchemy.migrations", "run_alembic_env"),
    ("loom.stores.sqlalchemy.migrations.alembic_env", "check"),
    ("loom.stores.sqlalchemy.migrations.alembic_env", "run_alembic_env"),
    ("loom.stores.sqlalchemy.plugin", "startup_checks"),
    ("loom.stores.sqlalchemy.rls", "create_schema"),
    ("loom.stores.sqlalchemy.rls", "rls_session_settings"),
    ("loom.stores.sqlalchemy.rls.integrity", "access_problems"),
    ("loom.stores.sqlalchemy.rls.integrity", "audit_months_covered"),
    ("loom.stores.sqlalchemy.rls.integrity", "audit_problems"),
    ("loom.stores.sqlalchemy.rls.integrity", "canonical_policies"),
    ("loom.stores.sqlalchemy.rls.integrity", "catalog_problems"),
    ("loom.stores.sqlalchemy.rls.integrity", "guard_problems"),
    ("loom.stores.sqlalchemy.rls.integrity", "owner_problems"),
    ("loom.stores.sqlalchemy.rls.integrity", "require_installed_revision"),
    ("loom.stores.sqlalchemy.rls.integrity", "startup_problems"),
    ("loom.stores.sqlalchemy.rls.integrity", "table_problems"),
    ("loom.stores.sqlalchemy.rls.provider", "actor_settings"),
    ("loom.stores.sqlalchemy.rls.provider", "rls_session_settings"),
    ("loom.stores.sqlalchemy.rls.provider", "scoped_session_settings"),
    ("loom.stores.sqlalchemy.scoped_ddl", "group_privilege_names"),
    ("loom.stores.sqlalchemy.scoped_ddl", "privilege_names"),
    ("loom.stores.sqlalchemy.scoped_ddl", "register_listeners"),
]


class TestRemovedEntryPoints:
    @pytest.mark.parametrize(
        "module",
        [
            "loom.stores.sqlalchemy.migrations.guard",
            "loom.stores.sqlalchemy.rls.audit",
            "loom.stores.sqlalchemy.rls.schema",
        ],
    )
    def test_the_removed_module_is_gone(self, module: str) -> None:
        with pytest.raises(ModuleNotFoundError):
            importlib.import_module(module)

    @pytest.mark.parametrize(
        ("module", "name"), _REMOVED_NAMES, ids=[".".join(n) for n in _REMOVED_NAMES]
    )
    def test_the_removed_name_is_gone(self, module: str, name: str) -> None:
        assert not hasattr(importlib.import_module(module), name)

    def test_a_partition_run_reaches_its_store_through_its_protection(self) -> None:
        fields = [field.name for field in dataclasses.fields(PartitionRun)]

        assert fields == ["protection", "table", "lock_timeout"]
