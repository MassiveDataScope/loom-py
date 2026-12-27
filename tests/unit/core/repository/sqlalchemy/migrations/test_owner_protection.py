"""A store without a guard: what its revisions carry and what it refuses."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace

import pytest
from alembic.operations import ops
from sqlalchemy import Column, Integer, MetaData

from loom.core.config import ConfigError
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.audited import AuditedTable
from loom.core.model.types import DateTime, Text
from loom.core.stores.database import SchemaUser
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations.operations import (
    DropPartitionsOp,
    GuardOperation,
    HandWrittenProtectOp,
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)
from loom.stores.sqlalchemy.rls.owner_protection import OwnerProtection
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.scoped_ddl import OWNER_OPTION
from loom.testing import make

Rewrite = Callable[
    [Sequence[ops.MigrateOperation], Sequence[ops.MigrateOperation]], ops.MigrationScript
]


class Ledger(BaseModel, RowScoped):
    __tablename__ = "ledgers"
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    unit: str = ScopedField(Text, primary_key=True, scope="unit")


class Visit(BaseModel, RowScoped):
    __tablename__ = "visits"
    __partition_by__ = ("RANGE", "at")
    company: str = ScopedField(Text, primary_key=True, scope="company")
    at: dt.datetime = ColumnField(DateTime(), primary_key=True)
    editor: str = ScopedField(Text, scope="editor", on="write", elevable=True)


@pytest.fixture
def owner_hook_store(hook_store: StoreSchema) -> StoreSchema:
    bootstrap = hook_store.bootstrap
    assert bootstrap is not None
    names = replace(bootstrap.names, guard=None)
    return replace(hook_store, bootstrap=replace(bootstrap, names=names))


class _Operations:
    """What an operation reads of Alembic's ``op``: the context's options and the bind."""

    def __init__(self, opts: Mapping[str, object]) -> None:
        self.opts = opts

    def get_context(self) -> _Operations:
        return self

    def get_bind(self) -> None:
        return None


@pytest.mark.parametrize("rewrite", ["owner_hook_store"], indirect=True)
class TestRevisionsWithoutAGuard:
    def test_a_scoped_table_is_protected_without_a_hatch_and_dropped_as_it_is(
        self, owner_hook_store: StoreSchema, rewrite: Rewrite
    ) -> None:
        table = owner_hook_store.metadata.tables["notes"]

        script = rewrite([ops.CreateTableOp.from_table(table)], [ops.DropTableOp.from_table(table)])

        assert [type(op) for op in script.upgrade_ops.ops] == [
            ops.CreateTableOp,
            ProtectScopedTableOp,
        ]
        assert [type(op) for op in script.downgrade_ops.ops] == [ops.DropTableOp]
        protect = script.upgrade_ops.ops[-1]
        assert isinstance(protect, ProtectScopedTableOp)
        assert protect.scopes == [
            {"col": "key", "scope": "holder", "on": "both", "boundary": True},
            {"col": "editor", "scope": "editor", "on": "write", "boundary": False},
        ]

    def test_a_scope_column_change_reprotects_without_a_hatch(self, rewrite: Rewrite) -> None:
        change = ops.ModifyTableOps("notes", [ops.DropColumnOp("notes", "editor")])

        added = ops.AddColumnOp("notes", Column("editor", Integer()))

        script = rewrite([change], [ops.ModifyTableOps("notes", [added])])

        assert script.upgrade_ops is not None and script.downgrade_ops is not None
        assert [type(op) for op in script.upgrade_ops.ops] == [
            UnprotectScopedTableOp,
            ops.ModifyTableOps,
            ProtectScopedTableOp,
        ]
        assert [type(op) for op in script.downgrade_ops.ops] == [
            UnprotectScopedTableOp,
            ops.ModifyTableOps,
            HandWrittenProtectOp,
        ]
        stop = script.downgrade_ops.ops[-1]
        assert isinstance(stop, HandWrittenProtectOp)
        assert "or with op.grant_table('notes', <readers>, <writers>)" in stop.message()

    def test_a_new_foreign_key_lifts_the_protection_only_where_it_is_validated(
        self, rewrite: Rewrite
    ) -> None:
        added = ops.CreateForeignKeyOp("fk_kind", "notes", "kinds", ["id"], ["id"])
        create = ops.ModifyTableOps("notes", [added])
        drop = ops.ModifyTableOps(
            "notes", [ops.DropConstraintOp("fk_kind", "notes", type_="foreignkey")]
        )

        script = rewrite([create], [drop])

        assert script.upgrade_ops is not None and script.downgrade_ops is not None
        assert [type(op) for op in script.upgrade_ops.ops] == [
            UnprotectScopedTableOp,
            ops.ModifyTableOps,
            ProtectScopedTableOp,
        ]
        assert script.downgrade_ops.ops == [drop]


class TestRefusals:
    @pytest.mark.parametrize(
        "operation",
        [OpenHatchOp(), DropPartitionsOp("notes")],
        ids=["hatch", "partitions"],
    )
    def test_a_guard_only_operation_is_refused(
        self, owner_hook_store: StoreSchema, operation: GuardOperation
    ) -> None:
        owner = OwnerProtection.from_store(owner_hook_store, purpose=GuardPurpose.MIGRATIONS)
        operations = _Operations({OWNER_OPTION: owner})

        with pytest.raises(ConfigError, match=r"needs schema\.guard"):
            operation.run(operations)

    def test_what_needs_a_guard_is_named_in_one_refusal(self) -> None:
        metadata = MetaData()
        compile_all(Visit, metadata=metadata)
        audited = make(
            AuditedTable,
            schema=None,
            name="entries",
            key_columns=("id",),
            excluded=frozenset(),
        )
        users = {"app_ops": make(SchemaUser, login=True, access="bypass")}
        scoped = scoped_tables(metadata)

        with pytest.raises(ConfigError) as refusal:
            OwnerProtection.require_supported(scoped, [audited], users, path="stores.default")

        message = str(refusal.value)
        assert message.startswith("stores.default declares no schema.guard")
        for named in ("(entries)", "(visits)", "(editor)", "(app_ops)"):
            assert named in message

    def test_a_guard_refuses_a_named_boundary_next_to_an_unnarrowed_scope(self) -> None:
        metadata = MetaData()
        compile_all(Ledger, metadata=metadata)
        scoped = scoped_tables(metadata)

        with pytest.raises(ConfigError, match=r"stores\.default: table ledgers.*unit"):
            SchemaGuard.require_expressible(scoped, path="stores.default")

    @pytest.mark.parametrize("method", ["require_guard", "document"])
    def test_bootstrap_needs_a_guard(self, owner_hook_store: StoreSchema, method: str) -> None:
        refused = getattr(owner_hook_store.bootstrap, method)

        with pytest.raises(ConfigError, match="roles and the empty schema must already exist"):
            refused()
