from __future__ import annotations

from collections.abc import Callable, Sequence

import pytest
import sqlalchemy
from alembic.autogenerate import render_python_code
from alembic.operations import ops
from sqlalchemy import Column, Integer, MetaData, Table

from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations import ScopeProtectionRewriter
from loom.stores.sqlalchemy.migrations.operations import (
    GrantTableOp,
    HandWrittenProtectOp,
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)

Rewrite = Callable[
    [Sequence[ops.MigrateOperation], Sequence[ops.MigrateOperation]], ops.MigrationScript
]

SCOPES = [
    {"col": "key", "scope": "holder", "on": "both", "elevable": False},
    {"col": "editor", "scope": "editor", "on": "write", "elevable": True},
]
PRIVILEGES = ["SELECT", "INSERT", "UPDATE", "DELETE"]


def _operation_types(operations: list[ops.MigrateOperation]) -> list[type]:
    return [type(op) for op in operations]


class TestMigrationHook:
    @pytest.mark.parametrize(
        ("table_name", "upgrade", "downgrade"),
        [
            (
                "notes",
                [OpenHatchOp, ops.CreateTableOp, ProtectScopedTableOp],
                [OpenHatchOp, UnprotectScopedTableOp, ops.DropTableOp],
            ),
            ("kinds", [ops.CreateTableOp, GrantTableOp], [ops.DropTableOp]),
            ("plain", [ops.CreateTableOp], [ops.DropTableOp]),
        ],
        ids=["scoped", "global-with-grants", "unscoped"],
    )
    def test_table_lifecycle(
        self,
        hook_store: StoreSchema,
        rewrite: Rewrite,
        table_name: str,
        upgrade: list[type],
        downgrade: list[type],
    ) -> None:
        table = hook_store.metadata.tables.get(table_name)
        if table is None:
            table = Table(table_name, MetaData(), Column("id", Integer(), primary_key=True))
        script = rewrite([ops.CreateTableOp.from_table(table)], [ops.DropTableOp.from_table(table)])

        assert (
            _operation_types(script.upgrade_ops.ops),
            _operation_types(script.downgrade_ops.ops),
        ) == (
            upgrade,
            downgrade,
        )

    def test_scope_change_reprotects_only_the_upgrade(
        self, scope_change: ops.MigrationScript
    ) -> None:
        assert (
            _operation_types(scope_change.upgrade_ops.ops),
            _operation_types(scope_change.downgrade_ops.ops),
        ) == (
            [OpenHatchOp, UnprotectScopedTableOp, ops.ModifyTableOps, ProtectScopedTableOp],
            [OpenHatchOp, UnprotectScopedTableOp, ops.ModifyTableOps, HandWrittenProtectOp],
        )
        protect = scope_change.upgrade_ops.ops[-1]
        assert isinstance(protect, ProtectScopedTableOp)
        assert (protect.table, protect.scopes, protect.privileges) == ("notes", SCOPES, PRIVILEGES)

    def test_running_the_rendered_downgrade_unprotects_then_stops_for_the_hand_written_protect(
        self, scope_change: ops.MigrationScript
    ) -> None:
        calls: list[str] = []

        class Recorder:
            def __getattr__(self, name: str) -> Callable[..., None]:
                return lambda *_args, **_kwargs: calls.append(name)

        namespace: dict[str, object] = {"op": Recorder(), "sa": sqlalchemy}
        code = render_python_code(scope_change.downgrade_ops)
        assert "op.unprotect_scoped_table('notes')" in code
        assert "raise NotImplementedError(" in code
        assert "op.protect_scoped_table('notes'" in code
        assert "protect_scoped_table('notes', [" not in code
        exec(f"def downgrade():\n    {code}\n", namespace)
        downgrade = namespace["downgrade"]
        assert callable(downgrade)

        with pytest.raises(NotImplementedError, match="notes"):
            downgrade()
        assert calls == ["open_hatch", "unprotect_scoped_table", "drop_column"]

    def test_changing_an_ordinary_column_is_left_alone(self, rewrite: Rewrite) -> None:
        modify = ops.ModifyTableOps("notes", [ops.AddColumnOp("notes", Column("extra", Integer()))])

        assert _operation_types(rewrite([modify], []).upgrade_ops.ops) == [ops.ModifyTableOps]

    def test_recreating_a_scoped_table_on_downgrade_requires_a_hand_written_protect(
        self, hook_store: StoreSchema, rewrite: Rewrite
    ) -> None:
        table = hook_store.metadata.tables["notes"]
        script = rewrite([ops.DropTableOp.from_table(table)], [ops.CreateTableOp.from_table(table)])

        assert (
            _operation_types(script.upgrade_ops.ops),
            _operation_types(script.downgrade_ops.ops),
        ) == (
            [OpenHatchOp, UnprotectScopedTableOp, ops.DropTableOp],
            [OpenHatchOp, ops.CreateTableOp, HandWrittenProtectOp],
        )

    def test_the_hook_never_opens_a_database_connection(self, hook_store: StoreSchema) -> None:
        table = hook_store.metadata.tables["notes"]
        script = ops.MigrationScript(
            "abc123", ops.UpgradeOps([ops.CreateTableOp.from_table(table)]), ops.DowngradeOps([])
        )

        class Context:
            @property
            def connection(self):
                raise AssertionError("the hook must not reach the database")

        ScopeProtectionRewriter(hook_store)(Context(), ("head",), [script])

    def test_the_generated_revision_carries_loom_operations_and_no_sql(
        self, hook_store: StoreSchema, rewrite: Rewrite
    ) -> None:
        notes = hook_store.metadata.tables["notes"]
        kinds = hook_store.metadata.tables["kinds"]
        script = rewrite(
            [ops.CreateTableOp.from_table(notes), ops.CreateTableOp.from_table(kinds)], []
        )

        code = render_python_code(script.upgrade_ops)

        assert "op.open_hatch()" in code
        assert f"op.protect_scoped_table('notes', {SCOPES!r}, {PRIVILEGES!r})" in code
        assert "op.grant_table('kinds', ['SELECT'], [])" in code
        assert "op.execute" not in code
        assert "SELECT " not in code
