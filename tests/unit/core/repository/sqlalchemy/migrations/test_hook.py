from __future__ import annotations

from collections.abc import Callable

import pytest
import sqlalchemy
from alembic.autogenerate import render_python_code
from alembic.operations import ops
from sqlalchemy import Column, Integer, MetaData, Table, Text

from loom.core.model import BaseModel, ColumnFieldSpec, Privilege, RowScoped
from loom.core.model.types import Integer as LoomInteger
from loom.core.model.types import String
from loom.core.model.types import Text as LoomText
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations.hook import (
    scope_protection_hook,
)
from loom.stores.sqlalchemy.migrations.operations import (
    GrantTableOp,
    HandWrittenProtectOp,
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)
from tests.unit.core.repository.sqlalchemy.migrations.conftest import StoreBuilder


class Note(BaseModel, RowScoped):
    __tablename__ = "notes"
    key: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="holder")
    id: int = ColumnFieldSpec.column(LoomInteger, primary_key=True, autoincrement=True)
    editor: str = ColumnFieldSpec.scoped(LoomText, scope="editor", on="write", elevable=True)
    body: str = ColumnFieldSpec.column(LoomText)


class Kind(BaseModel):
    __tablename__ = "kinds"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnFieldSpec.column(LoomInteger, primary_key=True, autoincrement=True)
    name: str = ColumnFieldSpec.column(LoomText)


@pytest.fixture
def application(build_store: StoreBuilder) -> StoreSchema:
    return build_store(
        Note, Kind, scope_sources={"holder": "identity.subject", "editor": "request.editor"}
    )


def _script(
    upgrade: list[ops.MigrateOperation], downgrade: list[ops.MigrateOperation] | None = None
) -> ops.MigrationScript:
    return ops.MigrationScript(
        "abc123", ops.UpgradeOps(upgrade), ops.DowngradeOps(downgrade or []), message="t"
    )


def _rewrite(schema: StoreSchema, script: ops.MigrationScript) -> ops.MigrationScript:
    hook = scope_protection_hook(schema)
    hook(None, ("head",), [script])
    return script


SCOPES = [
    {"col": "key", "scope": "holder", "on": "both", "elevable": False},
    {"col": "editor", "scope": "editor", "on": "write", "elevable": True},
]
PRIVILEGES = ["SELECT", "INSERT", "UPDATE", "DELETE"]
HATCH = ("open_hatch",)
PROTECT = ("protect_scoped_table", "notes", SCOPES, PRIVILEGES)
UNPROTECT = ("unprotect_scoped_table", "notes")
HAND_WRITTEN = ("hand_written_protect", "notes")


def _describe(op: ops.MigrateOperation) -> tuple[object, ...] | str:
    if isinstance(op, OpenHatchOp):
        return HATCH
    if isinstance(op, ProtectScopedTableOp):
        return ("protect_scoped_table", op.table, op.scopes, op.privileges)
    if isinstance(op, UnprotectScopedTableOp):
        return ("unprotect_scoped_table", op.table)
    if isinstance(op, HandWrittenProtectOp):
        return ("hand_written_protect", op.table)
    if isinstance(op, GrantTableOp):
        return ("grant_table", op.table, op.readers, op.writers)
    return type(op).__name__


def _sql(operations: list[ops.MigrateOperation]) -> list[tuple[object, ...] | str]:
    return [_describe(op) for op in operations]


def _scope_change() -> ops.MigrationScript:
    column = Column("editor", Text(), nullable=False)
    upgrade = ops.ModifyTableOps("notes", [ops.AddColumnOp("notes", column)])
    downgrade = ops.ModifyTableOps("notes", [ops.DropColumnOp("notes", "editor")])
    return _script([upgrade], [downgrade])


class TestMigrationHook:
    def test_creating_a_scoped_table_runs_under_the_hatch_and_protects_it(
        self, application: StoreSchema
    ) -> None:
        table = application.metadata.tables["notes"]
        script = _script([ops.CreateTableOp.from_table(table)], [ops.DropTableOp.from_table(table)])

        _rewrite(application, script)

        assert _sql(script.upgrade_ops.ops) == [HATCH, "CreateTableOp", PROTECT]
        assert _sql(script.downgrade_ops.ops) == [HATCH, UNPROTECT, "DropTableOp"]

    def test_creating_a_global_table_with_privileges_emits_its_grants(
        self, application: StoreSchema
    ) -> None:
        table = application.metadata.tables["kinds"]
        script = _script([ops.CreateTableOp.from_table(table)])

        _rewrite(application, script)

        assert _sql(script.upgrade_ops.ops) == [
            "CreateTableOp",
            ("grant_table", "kinds", ["SELECT"], []),
        ]

    def test_changing_a_scope_column_reprotects_the_table_with_the_head_scopes(
        self, application: StoreSchema
    ) -> None:
        script = _rewrite(application, _scope_change())

        assert _sql(script.upgrade_ops.ops) == [HATCH, UNPROTECT, "ModifyTableOps", PROTECT]

    def test_a_downgrade_changing_a_scope_column_never_reprotects_with_the_head_scopes(
        self, application: StoreSchema
    ) -> None:
        script = _rewrite(application, _scope_change())

        assert _sql(script.downgrade_ops.ops) == [HATCH, UNPROTECT, "ModifyTableOps", HAND_WRITTEN]

    def test_a_downgrade_recreating_a_scoped_table_never_protects_it_with_the_head_scopes(
        self, application: StoreSchema
    ) -> None:
        table = application.metadata.tables["notes"]
        script = _script([ops.DropTableOp.from_table(table)], [ops.CreateTableOp.from_table(table)])

        _rewrite(application, script)

        assert _sql(script.downgrade_ops.ops) == [HATCH, "CreateTableOp", HAND_WRITTEN]

    def test_the_downgrade_renders_a_not_implemented_error_asking_for_the_protect(
        self, application: StoreSchema
    ) -> None:
        script = _rewrite(application, _scope_change())

        code = render_python_code(script.downgrade_ops)

        assert "op.unprotect_scoped_table('notes')" in code
        assert "raise NotImplementedError(" in code
        assert "op.protect_scoped_table('notes'" in code
        assert "protect_scoped_table('notes', [" not in code

    def test_running_the_rendered_downgrade_unprotects_then_stops_for_the_hand_written_protect(
        self, application: StoreSchema
    ) -> None:
        script = _rewrite(application, _scope_change())
        calls: list[str] = []

        class Recorder:
            def __getattr__(self, name: str) -> Callable[..., None]:
                return lambda *_args, **_kwargs: calls.append(name)

        namespace: dict[str, object] = {"op": Recorder(), "sa": sqlalchemy}
        exec(f"def downgrade():\n    {render_python_code(script.downgrade_ops)}\n", namespace)
        downgrade = namespace["downgrade"]
        assert callable(downgrade)

        with pytest.raises(NotImplementedError, match="notes"):
            downgrade()
        assert calls == ["open_hatch", "unprotect_scoped_table", "drop_column"]

    def test_changing_an_ordinary_column_of_a_scoped_table_is_left_alone(
        self, application: StoreSchema
    ) -> None:
        modify = ops.ModifyTableOps("notes", [ops.AddColumnOp("notes", Column("extra", Integer()))])
        script = _script([modify])

        _rewrite(application, script)

        assert _sql(script.upgrade_ops.ops) == ["ModifyTableOps"]

    def test_dropping_a_scoped_table_unprotects_it_first(self, application: StoreSchema) -> None:
        script = _script([ops.DropTableOp.from_table(application.metadata.tables["notes"])])

        _rewrite(application, script)

        assert _sql(script.upgrade_ops.ops) == [HATCH, UNPROTECT, "DropTableOp"]

    def test_an_unscoped_table_without_privileges_is_untouched(
        self, application: StoreSchema
    ) -> None:
        plain = Table("plain", MetaData(), Column("id", Integer(), primary_key=True))
        script = _script([ops.CreateTableOp.from_table(plain)])

        _rewrite(application, script)

        assert _sql(script.upgrade_ops.ops) == ["CreateTableOp"]

    def test_the_hook_never_opens_a_database_connection(self, application: StoreSchema) -> None:
        script = _script([ops.CreateTableOp.from_table(application.metadata.tables["notes"])])

        class Context:
            @property
            def connection(self):
                raise AssertionError("the hook must not reach the database")

        scope_protection_hook(application)(Context(), ("head",), [script])

    def test_the_generated_revision_carries_loom_operations_and_no_sql(
        self, application: StoreSchema
    ) -> None:
        notes = application.metadata.tables["notes"]
        kinds = application.metadata.tables["kinds"]
        script = _script([ops.CreateTableOp.from_table(notes), ops.CreateTableOp.from_table(kinds)])
        _rewrite(application, script)

        code = render_python_code(script.upgrade_ops)

        assert "op.open_hatch()" in code
        assert f"op.protect_scoped_table('notes', {SCOPES!r}, {PRIVILEGES!r})" in code
        assert "op.grant_table('kinds', ['SELECT'], [])" in code
        assert "op.execute" not in code
        assert "SELECT " not in code

    def test_unprotect_renders_as_a_loom_operation(self, application: StoreSchema) -> None:
        script = _script([ops.DropTableOp.from_table(application.metadata.tables["notes"])])
        _rewrite(application, script)

        code = render_python_code(script.upgrade_ops)

        assert "op.unprotect_scoped_table('notes')" in code
