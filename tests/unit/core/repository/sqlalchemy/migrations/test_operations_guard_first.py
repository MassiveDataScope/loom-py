from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.migrations.operations import (
    GUARD_OPTION,
    EnsureRangePartitionsOp,
    GrantTableOp,
    GuardOperation,
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)
from loom.stores.sqlalchemy.scoped_ddl import (
    APP_FIRST,
    GRANT_TABLE,
    GUARD_FIRST,
    OPEN_HATCH,
    PROTECT,
    UNPROTECT,
)
from tests.helpers.recording_executor import RecordingExecutor

GUARDED = {"version_table_schema": "notes", GUARD_OPTION: "loom_guard_notes"}


class _Operations:
    def __init__(self, bind: RecordingExecutor, opts: dict[str, Any]) -> None:
        self.bind = bind
        self.context = SimpleNamespace(opts=opts)

    def get_bind(self) -> RecordingExecutor:
        return self.bind

    def get_context(self) -> SimpleNamespace:
        return self.context


@pytest.fixture
def bind() -> RecordingExecutor:
    return RecordingExecutor()


def _run(
    operation: GuardOperation, bind: RecordingExecutor, opts: dict[str, Any] = GUARDED
) -> None:
    operation.run(_Operations(bind, opts))


class TestGuardFirstOperations:
    @pytest.mark.parametrize(
        ("operation", "call"),
        [
            (OpenHatchOp(), OPEN_HATCH),
            (ProtectScopedTableOp("notes", [{"col": "owner_id"}], ["SELECT"]), PROTECT),
            (UnprotectScopedTableOp("notes"), UNPROTECT),
            (GrantTableOp("kinds", ["SELECT"], []), GRANT_TABLE),
        ],
        ids=["open_hatch", "protect", "unprotect", "grant"],
    )
    def test_each_operation_makes_its_call_with_the_guard_first(
        self, bind: RecordingExecutor, operation: GuardOperation, call: str
    ) -> None:
        _run(operation, bind)

        assert bind.statements == [GUARD_FIRST, call, APP_FIRST]

    def test_the_path_names_the_guard_then_restores_the_application_schema(
        self, bind: RecordingExecutor
    ) -> None:
        _run(OpenHatchOp(), bind)

        assert [bind.calls[0], bind.calls[-1]] == [
            (GUARD_FIRST, {"guard": "loom_guard_notes"}),
            (APP_FIRST, {"schema": "notes", "guard": "loom_guard_notes"}),
        ]

    def test_a_guard_operation_without_the_guard_option_is_refused(
        self, bind: RecordingExecutor
    ) -> None:
        with pytest.raises(ConfigError) as refused:
            _run(OpenHatchOp(), bind, {"version_table_schema": "notes"})

        assert str(refused.value) == (
            "guard operations run only through loom's RevisionLine.run_alembic_env"
        )

    def test_a_partition_operation_checks_the_guard_revision_before_calling_the_guard(
        self, bind: RecordingExecutor
    ) -> None:
        operation = EnsureRangePartitionsOp("note_events", "2026-01-01", "2026-02-01")

        with pytest.raises(ConfigError, match="not one this release"):
            _run(operation, bind)

        assert GUARD_FIRST not in bind.statements

    def test_a_python_error_inside_the_call_restores_the_application_path(
        self, bind: RecordingExecutor
    ) -> None:
        with pytest.raises(ValueError, match="not a usable SQL identifier"):
            _run(ProtectScopedTableOp("Bad Name", [], ["SELECT"]), bind)

        assert bind.statements == [GUARD_FIRST, APP_FIRST]

    def test_a_database_error_leaves_the_path_to_the_rollback_of_the_aborted_transaction(
        self,
    ) -> None:
        bind = RecordingExecutor({PROTECT: [DBAPIError(PROTECT, None, Exception("refused"))]})

        with pytest.raises(DBAPIError):
            _run(ProtectScopedTableOp("notes", [], ["SELECT"]), bind)

        assert bind.statements == [GUARD_FIRST, PROTECT]


class TestAlembicRegistration:
    @pytest.mark.parametrize(
        "operation_type", GuardOperation.__subclasses__(), ids=lambda kind: kind.__name__
    )
    def test_each_guard_operation_is_alembics_implementation_of_itself(
        self, operation_type: type[GuardOperation]
    ) -> None:
        context = MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True})
        guard = operation_type.__new__(operation_type)
        operations = Operations(context)

        with pytest.raises(ConfigError) as refused:
            operations.invoke(guard)

        assert str(refused.value) == (
            "guard operations run only through loom's RevisionLine.run_alembic_env"
        )
