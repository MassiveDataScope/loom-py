"""Unit tests for _WritePolicy dispatch — write-mode routing.

Verifies that:
* Every table write mode reaches its own backend hook and no other.
* HistorifySpec is routed to _do_historify (not any other handler).
* _do_historify validates missing-table policy before delegating.
* _do_historify materializes the frame, rebuilds the history once and
  writes its result through the create/replace
  hooks, releasing the existing frame before the write.
* Rows pinned for a write are released when the write fails.
* Temp specs and specs that are not a table write mode raise InternalError.
"""

from __future__ import annotations

import weakref
from dataclasses import replace
from typing import Any

import pytest

from loom.core.errors import InternalError
from loom.core.schema import SchemaMode
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._params import params
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target._history import (
    DeletePolicy,
    HistorifyInputMode,
    HistorifyRepairReport,
    HistorifySpec,
)
from loom.etl.declarative.target._table import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._temp import TempSpec
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.schema._schema import SchemaError, SchemaNotFoundError
from loom.etl.storage._config import MissingTablePolicy
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.doubles import RUN_2024
from tests.unit.etl.engines.doubles import NoParams, PassthroughSchema, RecordingWritePolicy


class _HistorifyWriter(RecordingWritePolicy):
    """A recording write policy whose rebuilt history is the frame plus ``-1``."""

    report: HistorifyRepairReport | None = None

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.rebuilds: list[tuple[Any, ...]] = []

    def _rebuild_history(
        self, frame: list[int], existing: Any, spec: HistorifySpec, params_instance: Any
    ) -> tuple[list[int], HistorifyRepairReport | None]:
        self.rebuilds.append((frame, spec, params_instance))
        return [*frame, -1], self.report


_DIM_PLAYERS = make(
    HistorifySpec,
    table_ref=TableRef("wh.dim_players"),
    keys=("player_id",),
    effective_date=params.run_date,
    mode=HistorifyInputMode.SNAPSHOT,
    track=("team_id",),
    delete_policy=DeletePolicy.CLOSE,
    schema_mode=SchemaMode.STRICT,
)


class TestHistorifyDispatch:
    def test_historify_runs_the_transform_once_on_the_materialized_frame(self) -> None:
        spec, params_obj = _DIM_PLAYERS, object()
        writer = _HistorifyWriter(exists=True)

        writer.write([10, 20], spec, params_obj)

        assert writer.rebuilds == [([10, 20], spec, params_obj)]


class TestHistorifyMissingTablePolicy:
    def test_missing_table_with_overwrite_schema_allows_creation(self) -> None:
        writer = _HistorifyWriter(exists=False, missing_table_policy=MissingTablePolicy.SCHEMA_MODE)
        spec = replace(_DIM_PLAYERS, schema_mode=SchemaMode.OVERWRITE)
        writer.write([1], spec, None)
        assert len(writer.rebuilds) == 1

    def test_missing_table_with_create_policy_allows_creation(self) -> None:
        writer = _HistorifyWriter(exists=False, missing_table_policy=MissingTablePolicy.CREATE)
        writer.write([1], _DIM_PLAYERS, None)
        assert len(writer.rebuilds) == 1

    def test_missing_table_with_schema_mode_strict_raises(self) -> None:
        writer = _HistorifyWriter(exists=False, missing_table_policy=MissingTablePolicy.SCHEMA_MODE)
        spec = replace(_DIM_PLAYERS, schema_mode=SchemaMode.STRICT)
        with pytest.raises(SchemaNotFoundError):
            writer.write([1], spec, None)

    @pytest.mark.parametrize(
        "schema_mode", [SchemaMode.OVERWRITE, SchemaMode.STRICT], ids=["overwrite", "strict"]
    )
    def test_missing_table_with_error_policy_raises_regardless_of_schema_mode(
        self, schema_mode: SchemaMode
    ) -> None:
        writer = _HistorifyWriter(exists=False, missing_table_policy=MissingTablePolicy.ERROR)
        spec = replace(_DIM_PLAYERS, schema_mode=schema_mode)

        with pytest.raises(SchemaNotFoundError):
            writer.write([1], spec, None)


class TestHistorifyDoesNotAffectTempDispatch:
    def test_a_temp_spec_raises_internal_error(self) -> None:
        from loom.etl.temp import TempScope

        writer = _HistorifyWriter()
        temp = TempSpec(temp_name="x", temp_scope=TempScope.ATTEMPT)
        handled_by_the_store = "TEMP writes are handled by TempStore in ETLExecutor"
        with pytest.raises(InternalError, match=handled_by_the_store):
            writer.write([1], temp, None)  # type: ignore[arg-type]


class TestHistorifyRepairReportPassthrough:
    def test_none_returned_when_historify_returns_none(self) -> None:
        writer = _HistorifyWriter(exists=True)
        spec = _DIM_PLAYERS
        result = writer._do_historify([1], writer.table_of(spec.table_ref), spec, None)
        assert result is None

    def test_repair_report_returned_and_logged_when_transform_reports(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        report = make(HistorifyRepairReport, dates_requiring_rerun=("2025-01-01",))
        writer = _HistorifyWriter(exists=True)
        writer.report = report
        spec = _DIM_PLAYERS

        result = writer._do_historify([1], writer.table_of(spec.table_ref), spec, None)

        assert result is report
        [fields] = CapturedLog(caplog).named(ETLEvent.HISTORIFY_RERUN_REQUIRED)
        assert fields[ETLKey.TABLE] == "wh.dim_players"
        assert fields[ETLKey.RERUN_DATES] == ["2025-01-01"]


class _Existing:
    """Weak-referenceable stand-in for the existing target frame."""


_ALIGNED = 0


class _MarkingSchema(PassthroughSchema):
    """A physical schema whose alignment appends the ``_ALIGNED`` marker to the frame."""

    def align(self, frame: Any, mode: SchemaMode) -> Any:
        return [*frame, _ALIGNED]


class TestHistorifyResultWrite:
    def test_first_run_creates_table_with_partition_scope(self) -> None:
        writer = _HistorifyWriter(exists=False, missing_table_policy=MissingTablePolicy.CREATE)
        writer.write([1], replace(_DIM_PLAYERS, partition_scope=("season",)), None)
        assert writer.writes == [("create", [1, -1], ("season",))]

    def test_existing_table_is_replaced(self) -> None:
        writer = _HistorifyWriter(exists=True)
        writer.write([1], _DIM_PLAYERS, None)
        assert writer.writes == [("replace", [1, -1], SchemaMode.STRICT)]

    def test_the_result_is_aligned_to_the_physical_schema_of_the_existing_table(self) -> None:
        writer = _HistorifyWriter(schema=_MarkingSchema())

        writer.write([1], _DIM_PLAYERS, None)

        assert writer.writes == [("replace", [1, -1, _ALIGNED], SchemaMode.STRICT)]

    def test_existing_table_with_partition_scope_replaces_by_the_scope(self) -> None:
        writer = _HistorifyWriter(exists=True)
        writer.write([1], replace(_DIM_PLAYERS, partition_scope=("season",)), None)
        predicate = '("season" = 1) OR ("season" = -1) OR ("season" = 0)'
        assert writer.writes == [("replace_where", [1, -1], predicate, "historify")]

    def test_no_rows_read_or_rebuilt_replaces_nothing_and_warns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class _EmptyWriter(RecordingWritePolicy):
            def _read_existing_data(self, table: Any, frame: Any, spec: Any) -> list[int]:
                return []

            def _rebuild_history(self, *args: Any) -> tuple[list[int], None]:
                return [], None

        writer = _EmptyWriter()
        writer.write([], replace(_DIM_PLAYERS, partition_scope=("season",)), None)

        assert writer.writes == []
        [fields] = CapturedLog(caplog).named(ETLEvent.REPLACE_PARTITIONS_EMPTY)
        assert fields[ETLKey.TABLE] == "wh.dim_players"

    def test_existing_frame_is_released_before_the_write(self) -> None:
        class _TrackingWriter(_HistorifyWriter):
            existing_ref: weakref.ref[_Existing]
            alive_at_write: bool | None = None

            def _read_existing_data(self, table: Any, frame: Any, spec: Any) -> Any:
                existing = _Existing()
                self.existing_ref = weakref.ref(existing)
                return existing

            def _replace(self, prepared: Any) -> None:
                self.alive_at_write = self.existing_ref() is not None

        writer = _TrackingWriter()
        writer.write([1], _DIM_PLAYERS, None)
        assert writer.alive_at_write is False


_TABLE_REF = TableRef("wh.players")

_WRITE_MODES: tuple[tuple[Any, str], ...] = (
    (AppendSpec(table_ref=_TABLE_REF), "append"),
    (ReplaceSpec(table_ref=_TABLE_REF), "replace"),
    (
        ReplaceBySpec(table_ref=_TABLE_REF, columns=("season",)),
        "replace_where",
    ),
    (
        ReplacePartitionValuesSpec(
            table_ref=_TABLE_REF, values=(("season", params.run_date.year),)
        ),
        "replace_where",
    ),
    (
        ReplaceWhereSpec(
            table_ref=_TABLE_REF,
            replace_predicate=col("season") == params.run_date.year,
        ),
        "replace_where",
    ),
    (UpsertSpec(table_ref=_TABLE_REF, declared_keys=("player_id",)), "merge"),
    (UpdateSpec(table_ref=_TABLE_REF, declared_keys=("player_id",)), "merge"),
    (_DIM_PLAYERS, "replace"),
)


class TestWriteModeRouting:
    @pytest.mark.parametrize(
        ("spec", "hook"), _WRITE_MODES, ids=[type(spec).__name__ for spec, _ in _WRITE_MODES]
    )
    def test_a_write_mode_reaches_only_its_own_hook(self, spec: Any, hook: str) -> None:
        writer = _HistorifyWriter(exists=True)

        writer.write([1], spec, RUN_2024)

        assert [write[0] for write in writer.writes] == [hook]

    def test_a_spec_that_is_not_a_table_write_mode_raises(self) -> None:
        writer = _HistorifyWriter(exists=True)
        spec = ModelBoundSpec(table_ref=TableRef("t"))
        with pytest.raises(InternalError, match="Unsupported target spec"):
            writer.write([1], spec, None)


class TestReplaceWherePredicateOrder:
    """The predicate is compiled before the frame is materialised."""

    class _FailingWriter(RecordingWritePolicy):
        def _materialize_for_write(self, frame: list[int], streaming: bool) -> list[int]:
            raise SchemaError("null-dtype column")

    def test_a_predicate_naming_a_param_the_run_lacks_fails_before_materialization(
        self,
    ) -> None:
        writer = self._FailingWriter()
        spec = ReplaceWhereSpec(
            table_ref=_TABLE_REF,
            replace_predicate=col("season") == params.run_date.year,
        )

        with pytest.raises(AttributeError, match="run_date"):
            writer.write([1], spec, NoParams())


class TestPinnedRows:
    def test_pinned_rows_are_released_when_the_refresh_before_the_write_fails(self) -> None:
        writer = RecordingWritePolicy(refresh_error=OSError("log unreadable"))
        spec = ReplaceSpec(table_ref=_TABLE_REF, allow_empty=False)

        with pytest.raises(OSError, match="log unreadable"):
            writer.write([1], spec, None)

        assert writer.released == [[1]]
