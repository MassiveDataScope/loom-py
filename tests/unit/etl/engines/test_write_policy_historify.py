"""Unit tests for _WritePolicy dispatch — write-mode routing.

Verifies that:
* Every table write mode reaches its own backend hook and no other.
* HistorifySpec is routed to _do_historify (not any other handler).
* _do_historify validates missing-table policy before delegating.
* _do_historify materializes the frame, runs the SCD2 transform with the
  engine's _historify_ops and writes its result through the create/replace
  hooks, releasing the existing frame before the write.
* Temp specs still raise TypeError.
* Specs that are not a table write mode raise TypeError.
"""

from __future__ import annotations

import weakref
from typing import Any

import pytest

from loom.core.errors import InternalError
from loom.core.schema import SchemaMode
from loom.etl import col
from loom.etl.declarative._declared_table import ModelBoundSpec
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
from loom.etl.engines import _write_policy
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.schema._schema import SchemaError, SchemaNotFoundError
from loom.etl.storage._config import MissingTablePolicy
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.doubles import RUN_2024
from tests.unit.etl.engines.doubles import NoParams, PassthroughSchema, RecordingWritePolicy

# ---------------------------------------------------------------------------
# Minimal concrete _WritePolicy for testing dispatch
# ---------------------------------------------------------------------------


class _FakeHistorifyOps:
    """Engine stand-in: the patched transform records its calls here."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.report: HistorifyRepairReport | None = None


def _fake_scd2_transform(
    ops: _FakeHistorifyOps,
    frame: list[int],
    existing: Any,
    spec: HistorifySpec,
    params_instance: Any,
) -> tuple[list[int], HistorifyRepairReport | None]:
    ops.calls.append((frame, spec, params_instance))
    return [*frame, -1], ops.report


@pytest.fixture
def fake_scd2_transform(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_write_policy, "scd2_transform", _fake_scd2_transform)


def _writer(
    *,
    exists: bool = True,
    policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
    schema: PassthroughSchema | None = None,
) -> RecordingWritePolicy:
    """A recording write policy whose historify transform is the fake one."""
    return RecordingWritePolicy(
        exists=exists, schema=schema, missing_table_policy=policy, historify_ops=_FakeHistorifyOps()
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _spec(
    effective_date: Any = params.run_date,
    schema_mode: SchemaMode = SchemaMode.STRICT,
    partition_scope: tuple[str, ...] | None = None,
) -> HistorifySpec:
    return HistorifySpec(
        table_ref=TableRef("wh.dim_players"),
        keys=("player_id",),
        effective_date=effective_date,
        mode=HistorifyInputMode.SNAPSHOT,
        track=("team_id",),
        delete_policy=DeletePolicy.CLOSE,
        partition_scope=partition_scope,
        schema_mode=schema_mode,
    )


# ---------------------------------------------------------------------------
# Dispatch routing
# ---------------------------------------------------------------------------


class TestHistorifyDispatch:
    def test_historify_spec_routes_to_do_historify(self, fake_scd2_transform: None) -> None:
        writer = _writer(exists=True)
        writer.write([1, 2, 3], _spec(), object())
        assert len(writer.historify_ops.calls) == 1

    def test_historify_receives_materialized_frame(self, fake_scd2_transform: None) -> None:
        writer = _writer(exists=True)
        frame = [10, 20]
        writer.write(frame, _spec(), None)
        received_frame, _, _ = writer.historify_ops.calls[0]
        assert received_frame == [10, 20]

    def test_historify_receives_spec(self, fake_scd2_transform: None) -> None:
        spec = _spec()
        writer = _writer(exists=True)
        writer.write([1], spec, None)
        _, received_spec, _ = writer.historify_ops.calls[0]
        assert received_spec is spec

    def test_historify_receives_params_instance(self, fake_scd2_transform: None) -> None:
        params_obj = object()
        writer = _writer(exists=True)
        writer.write([1], _spec(), params_obj)
        _, _, received_params = writer.historify_ops.calls[0]
        assert received_params is params_obj

    def test_non_historify_spec_not_routed_to_historify(self) -> None:
        writer = _writer(exists=True)
        append = AppendSpec(table_ref=TableRef("t.out"))
        writer.write([1], append, None)
        assert writer.historify_ops.calls == []


# ---------------------------------------------------------------------------
# Missing-table policy enforcement
# ---------------------------------------------------------------------------


class TestHistorifyMissingTablePolicy:
    def test_missing_table_with_overwrite_schema_allows_creation(
        self, fake_scd2_transform: None
    ) -> None:
        writer = _writer(exists=False, policy=MissingTablePolicy.SCHEMA_MODE)
        spec = _spec(schema_mode=SchemaMode.OVERWRITE)
        writer.write([1], spec, None)
        # No error raised — _historify is called
        assert len(writer.historify_ops.calls) == 1

    def test_missing_table_with_create_policy_allows_creation(
        self, fake_scd2_transform: None
    ) -> None:
        writer = _writer(exists=False, policy=MissingTablePolicy.CREATE)
        writer.write([1], _spec(), None)
        assert len(writer.historify_ops.calls) == 1

    def test_missing_table_with_schema_mode_strict_raises(self) -> None:
        writer = _writer(exists=False, policy=MissingTablePolicy.SCHEMA_MODE)
        spec = _spec(schema_mode=SchemaMode.STRICT)
        with pytest.raises(SchemaNotFoundError):
            writer.write([1], spec, None)

    def test_missing_table_with_error_policy_raises_regardless_of_schema_mode(self) -> None:
        for schema_mode in (SchemaMode.OVERWRITE, SchemaMode.STRICT):
            writer = _writer(exists=False, policy=MissingTablePolicy.ERROR)
            spec = _spec(schema_mode=schema_mode)
            with pytest.raises(SchemaNotFoundError):
                writer.write([1], spec, None)

    def test_existing_table_always_delegates_to_historify(self, fake_scd2_transform: None) -> None:
        writer = _writer(exists=True)
        writer.write([1], _spec(), None)
        assert len(writer.historify_ops.calls) == 1


# ---------------------------------------------------------------------------
# Temp targets still raise TypeError
# ---------------------------------------------------------------------------


class TestHistorifyDoesNotAffectTempDispatch:
    def test_temp_spec_still_raises_type_error(self) -> None:
        from loom.etl.checkpoint import CheckpointScope

        writer = _writer()
        temp = TempSpec(temp_name="x", temp_scope=CheckpointScope.RUN)
        with pytest.raises(InternalError, match="temp targets"):
            writer.write([1], temp, None)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# _do_historify return value (repair report passthrough)
# ---------------------------------------------------------------------------


class TestHistorifyRepairReportPassthrough:
    def test_none_returned_when_historify_returns_none(self, fake_scd2_transform: None) -> None:
        writer = _writer(exists=True)
        spec = _spec()
        result = writer._do_historify([1], writer.table_of(spec.table_ref), spec, None)
        assert result is None

    def test_repair_report_returned_and_logged_when_transform_reports(
        self, fake_scd2_transform: None, caplog: pytest.LogCaptureFixture
    ) -> None:
        report = make(HistorifyRepairReport, dates_requiring_rerun=("2025-01-01",))
        writer = _writer(exists=True)
        writer.historify_ops.report = report
        spec = _spec()

        result = writer._do_historify([1], writer.table_of(spec.table_ref), spec, None)

        assert result is report
        [fields] = CapturedLog(caplog).named(EtlEvent.HISTORIFY_RERUN_REQUIRED)
        assert fields[EtlKey.TABLE] == "wh.dim_players"
        assert fields[EtlKey.RERUN_DATES] == ["2025-01-01"]


# ---------------------------------------------------------------------------
# Historify result write
# ---------------------------------------------------------------------------


class _Existing:
    """Weak-referenceable stand-in for the existing target frame."""


_ALIGNED = 0


class _MarkingSchema(PassthroughSchema):
    """A physical schema whose alignment appends the ``_ALIGNED`` marker to the frame."""

    def align(self, frame: Any, mode: SchemaMode) -> Any:
        return [*frame, _ALIGNED]


class TestHistorifyResultWrite:
    def test_first_run_creates_table_with_partition_scope(self, fake_scd2_transform: None) -> None:
        writer = _writer(exists=False, policy=MissingTablePolicy.CREATE)
        writer.write([1], _spec(partition_scope=("season",)), None)
        assert writer.writes == [("create", [1, -1], ("season",))]

    def test_existing_table_is_replaced(self, fake_scd2_transform: None) -> None:
        writer = _writer(exists=True)
        writer.write([1], _spec(), None)
        assert writer.writes == [("replace", [1, -1], SchemaMode.STRICT)]

    def test_the_result_is_aligned_to_the_physical_schema_of_the_existing_table(
        self, fake_scd2_transform: None
    ) -> None:
        writer = _writer(schema=_MarkingSchema())

        writer.write([1], _spec(), None)

        assert writer.writes == [("replace", [1, -1, _ALIGNED], SchemaMode.STRICT)]

    def test_existing_table_with_partition_scope_replaces_by_the_scope(
        self, fake_scd2_transform: None
    ) -> None:
        writer = _writer(exists=True)
        writer.write([1], _spec(partition_scope=("season",)), None)
        assert writer.writes == [
            ("replace_where", [1, -1], "(season = 1) OR (season = -1)", "historify")
        ]

    def test_existing_frame_is_released_before_the_write(self, fake_scd2_transform: None) -> None:
        class _TrackingWriter(RecordingWritePolicy):
            existing_ref: weakref.ref[_Existing]
            alive_at_write: bool | None = None

            def _read_existing_data(self, table: Any, frame: Any, spec: Any) -> Any:
                existing = _Existing()
                self.existing_ref = weakref.ref(existing)
                return existing

            def _replace(self, prepared: Any) -> None:
                self.alive_at_write = self.existing_ref() is not None

        writer = _TrackingWriter(historify_ops=_FakeHistorifyOps())
        writer.write([1], _spec(), None)
        assert writer.alive_at_write is False


# ---------------------------------------------------------------------------
# Write-mode routing — every mode reaches its own hook
# ---------------------------------------------------------------------------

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
    (_spec(), "replace"),
)


class TestWriteModeRouting:
    @pytest.mark.parametrize(
        ("spec", "hook"), _WRITE_MODES, ids=[type(spec).__name__ for spec, _ in _WRITE_MODES]
    )
    def test_a_write_mode_reaches_only_its_own_hook(
        self, spec: Any, hook: str, fake_scd2_transform: None
    ) -> None:
        writer = _writer(exists=True)

        writer.write([1], spec, RUN_2024)

        assert [write[0] for write in writer.writes] == [hook]

    def test_a_spec_that_is_not_a_table_write_mode_raises(self) -> None:
        writer = _writer(exists=True)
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
