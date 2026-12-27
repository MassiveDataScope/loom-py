"""A store without a guard: what its revisions carry and what it refuses."""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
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
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)
from loom.stores.sqlalchemy.migrations.owner_revision import OwnerRevision
from loom.stores.sqlalchemy.rls.owner_protection import OwnerProtection
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.scoped_ddl import OWNER_OPTION
from loom.testing import make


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


@pytest.fixture
def revision(owner_hook_store: StoreSchema) -> OwnerRevision:
    """A revision over a database that protects ``notes`` as its model declares."""
    return OwnerRevision(owner_hook_store, protected=frozenset({"notes"}), drifted=frozenset())


class TestRevisionsWithoutAGuard:
    def test_a_scoped_table_is_protected_without_a_hatch_and_dropped_as_it_is(
        self, revision: OwnerRevision
    ) -> None:
        table = revision.store.metadata.tables["notes"]
        drop = ops.DropTableOp.from_table(table)

        created, protect = revision.upgrade([ops.CreateTableOp.from_table(table)])

        assert isinstance(created, ops.CreateTableOp)
        assert isinstance(protect, ProtectScopedTableOp)
        assert protect.scopes == [
            {"col": "key", "scope": "holder", "on": "both", "boundary": True},
            {"col": "editor", "scope": "editor", "on": "write", "boundary": False},
        ]
        assert revision.downgrade([drop]) == [drop]

    @pytest.mark.parametrize(
        "change",
        [
            ops.DropColumnOp("notes", "editor"),
            ops.AddColumnOp("notes", Column("editor", Integer())),
            ops.CreateForeignKeyOp("fk_kind", "notes", "kinds", ["id"], ["id"]),
            ops.CreateForeignKeyOp("fk_note", "kinds", "notes", ["id"], ["id"]),
        ],
        ids=["scope-dropped", "scope-added", "key-from-it", "key-to-it"],
    )
    def test_a_change_the_protection_blocks_runs_without_it(
        self, revision: OwnerRevision, change: ops.MigrateOperation
    ) -> None:
        modified = ops.ModifyTableOps("notes", [change])

        lifted, kept, protect = revision.upgrade([modified])

        assert isinstance(lifted, UnprotectScopedTableOp)
        assert kept is modified
        assert isinstance(protect, ProtectScopedTableOp)

    def test_dropping_a_foreign_key_keeps_the_protection(self, revision: OwnerRevision) -> None:
        drop = ops.DropConstraintOp("fk_kind", "notes", type_="foreignkey")
        modified = ops.ModifyTableOps("notes", [drop])

        assert revision.downgrade([modified]) == [modified]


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
        assert '"read_all" or "write_all"' in message
        for named in ("(entries)", "(visits)", "(editor)", "(app_ops)"):
            assert named in message

    def test_a_guard_refuses_a_named_boundary_next_to_an_unnarrowed_scope(self) -> None:
        metadata = MetaData()
        compile_all(Ledger, metadata=metadata)
        scoped = scoped_tables(metadata)

        with pytest.raises(ConfigError, match=r"stores\.default: table ledgers.*unit"):
            SchemaGuard.require_expressible(scoped, path="stores.default")

    @pytest.mark.parametrize("method", ["require_guard", "document"])
    def test_a_guard_call_needs_a_guard(self, owner_hook_store: StoreSchema, method: str) -> None:
        refused = getattr(owner_hook_store.bootstrap, method)

        with pytest.raises(ConfigError) as refusal:
            refused()

        assert str(refusal.value) == (
            f"schema {owner_hook_store.require_bootstrap('migrations').schema!r} declares no "
            "schema.guard, which this operation needs: declare schema.guard"
        )
