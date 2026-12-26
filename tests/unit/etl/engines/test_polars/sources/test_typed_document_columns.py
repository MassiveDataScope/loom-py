"""Pin per-value readings through both document source readers."""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from loom.etl.declarative.source._from_dynamodb import FromDynamoDB
from loom.etl.engines.polars.sources._dynamodb import DynamoDBSourceReader
from loom.etl.engines.polars.sources._mongo_batch import MongoBatchProcessor, _SchemaPlan
from loom.etl.event import ETLEvent, ETLKey, SchemaDrift
from loom.etl.schema._schema import (
    CategoricalType,
    ColumnSchema,
    DatetimeType,
    DecimalType,
    DurationType,
    EnumType,
    FrameType,
    ListType,
    LoomDtype,
    StructField,
    StructType,
)
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.engines.test_polars.sources._doubles import FakeDynamoDBClient

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.unit.etl.engines.test_polars.sources._doubles import DocumentRead

_VALUE = "value"
_DATE = date(2026, 1, 2)
_NOON = datetime(2026, 1, 2, 12, tzinfo=UTC)
_NOON_Z = "2026-01-02T12:00:00Z"
_NOON_NAIVE = "2026-01-02T12:00:00"
_ZONED = make(DatetimeType, time_unit="us", time_zone="UTC")
_NAIVE = make(DatetimeType, time_unit="us", time_zone=None)
_PRICE = make(DecimalType, precision=4, scale=2)


class TestTypedDocumentColumns:
    @pytest.mark.parametrize("batch_size", [1, 2, 6], ids=["single", "paired", "whole"])
    @pytest.mark.parametrize(
        ("dtype", "polars_dtype", "values", "expected", "refused"),
        [
            pytest.param(
                LoomDtype.INT64,
                pl.Int64,
                [5, "5", 5.0, 5.5, "abc", 7],
                [5, 5, 5, None, None, 7],
                2,
                id="int",
            ),
            pytest.param(
                LoomDtype.FLOAT64,
                pl.Float64,
                [1.5, "2.5", 2, True, "abc", float("nan")],
                [1.5, 2.5, 2.0, None, None, float("nan")],
                2,
                id="float",
            ),
            pytest.param(
                _PRICE,
                pl.Decimal(4, 2),
                ["12.50", 12.5, 3, "1.005", "abc", "100.00"],
                [Decimal("12.50"), Decimal("12.50"), Decimal(3), Decimal("1.01"), None, None],
                2,
                id="decimal",
            ),
            pytest.param(
                LoomDtype.BOOLEAN,
                pl.Boolean,
                [True, "false", 1, 0, "yes", 2],
                [True, False, True, False, None, None],
                2,
                id="bool",
            ),
            pytest.param(
                LoomDtype.DATE,
                pl.Date,
                [_DATE, "2026-01-02", "2026-01-02", _NOON, 5, _NOON_Z],
                [_DATE, _DATE, _DATE, None, None, None],
                3,
                id="date",
            ),
            pytest.param(
                _ZONED,
                pl.Datetime("us", "UTC"),
                [_NOON, _NOON_Z, _NOON_NAIVE, 1767355200, 1767355200000, "abc"],
                [_NOON, _NOON, _NOON, _NOON, None, None],
                2,
                id="datetime",
            ),
            pytest.param(
                LoomDtype.TIME,
                pl.Time,
                [time(12), "12:00:00", "12:00:00Z", "12:00", " 12:00:00 ", 43200],
                [time(12), time(12), time(12), None, None, None],
                3,
                id="time",
            ),
        ],
    )
    def test_declared_values_and_refusals_are_independent_of_batch_boundaries(
        self,
        document_read: DocumentRead,
        caplog: pytest.LogCaptureFixture,
        batch_size: int,
        dtype: FrameType,
        polars_dtype: pl.DataType,
        values: list[object],
        expected: list[object],
        refused: int,
    ) -> None:
        rows = [{_VALUE: value} for value in values]

        actual = document_read(rows, batch_size, {_VALUE: dtype}).collect()

        assert_frame_equal(actual, pl.DataFrame({_VALUE: expected}, schema={_VALUE: polars_dtype}))
        self._assert_refusals(CapturedLog(caplog), refused, refused)

    @pytest.mark.parametrize("document_read", ["mongo"], indirect=True, ids=["mongo-bson"])
    def test_mongo_datetimes_survive_a_kind_conflict(self, document_read: DocumentRead) -> None:
        rows = [{_VALUE: _NOON}] * 3 + [{_VALUE: _NOON_Z}]

        actual = document_read(rows, 4, {_VALUE: _ZONED}).collect()

        assert actual[_VALUE].to_list() == [_NOON] * 4

    @pytest.mark.usefixtures("non_utc_process_timezone")
    @pytest.mark.parametrize("batch_size", [1, 2, 6], ids=["single", "paired", "whole"])
    @pytest.mark.parametrize(
        ("dtype", "polars_dtype", "expected"),
        [
            pytest.param(_NAIVE, pl.Datetime("us"), datetime(2026, 1, 2, 12), id="naive"),
            pytest.param(_ZONED, pl.Datetime("us", "UTC"), _NOON, id="utc"),
            pytest.param(
                make(DatetimeType, time_unit="us", time_zone="Europe/Madrid"),
                pl.Datetime("us", "Europe/Madrid"),
                datetime(2026, 1, 2, 13, tzinfo=ZoneInfo("Europe/Madrid")),
                id="madrid",
            ),
        ],
    )
    def test_datetime_awareness_means_utc(
        self,
        document_read: DocumentRead,
        batch_size: int,
        dtype: FrameType,
        polars_dtype: pl.DataType,
        expected: datetime,
    ) -> None:
        rows = [
            {_VALUE: value} for value in (_NOON, _NOON_Z, "2026-01-02T14:00:00+02:00", _NOON_NAIVE)
        ]

        actual = document_read(rows, batch_size, {_VALUE: dtype}).collect()

        assert_frame_equal(
            actual, pl.DataFrame({_VALUE: [expected] * 4}, schema={_VALUE: polars_dtype})
        )

    def test_datetime_ticks_are_normalized_before_frame_construction(self) -> None:
        processor = MongoBatchProcessor()
        rows: list[dict[str, Any]] = [{_VALUE: _NOON_NAIVE}, {_VALUE: "2026-01-02T14:00:00+02:00"}]

        processor.build_frame(rows, {_VALUE: pl.Datetime("ns", "UTC")})

        assert [row[_VALUE] for row in rows] == [1767355200000000000] * 2

    @pytest.mark.parametrize(
        ("dtype", "polars_dtype", "value", "expected"),
        [
            pytest.param(LoomDtype.INT8, pl.Int8, 300, None, id="int8-high"),
            pytest.param(LoomDtype.INT64, pl.Int64, 2**70, None, id="int64-high"),
            pytest.param(LoomDtype.UINT8, pl.UInt8, -1, None, id="uint8-negative"),
            pytest.param(LoomDtype.UINT64, pl.UInt64, str(2**64 - 1), 2**64 - 1, id="uint64-max"),
            pytest.param(LoomDtype.UINT64, pl.UInt64, str(2**64), None, id="uint64-high"),
            pytest.param(LoomDtype.INT64, pl.Int64, " 5 ", None, id="padded-int"),
            pytest.param(LoomDtype.FLOAT64, pl.Float64, " 5 ", None, id="padded-float"),
            pytest.param(LoomDtype.INT64, pl.Int64, "", None, id="empty"),
            pytest.param(LoomDtype.INT64, pl.Int64, "+5", None, id="signed-text"),
            pytest.param(LoomDtype.INT64, pl.Int64, "005", None, id="leading-zeros"),
            pytest.param(LoomDtype.INT64, pl.Int64, "1_000", None, id="grouped-digits"),
            pytest.param(LoomDtype.DATE, pl.Date, "20260102", None, id="compact-date"),
            pytest.param(
                _ZONED, pl.Datetime("us", "UTC"), "2026-01-02", None, id="date-only-datetime"
            ),
            pytest.param(LoomDtype.INT64, pl.Int64, {"key": 5}, None, id="scalar-object"),
            pytest.param(LoomDtype.INT64, pl.Int64, [5], None, id="scalar-list"),
            pytest.param(LoomDtype.INT64, pl.Int64, b"5", None, id="scalar-bytes"),
        ],
    )
    def test_scalar_cell_keeps_target_dtype(
        self,
        document_read: DocumentRead,
        caplog: pytest.LogCaptureFixture,
        dtype: FrameType,
        polars_dtype: pl.DataType,
        value: object,
        expected: object,
    ) -> None:
        rows = [{_VALUE: value}]

        actual = document_read(rows, 1, {_VALUE: dtype}).collect()

        assert_frame_equal(
            actual, pl.DataFrame({_VALUE: [expected]}, schema={_VALUE: polars_dtype})
        )
        refused = int(expected is None)
        self._assert_refusals(CapturedLog(caplog), refused, refused)

    @pytest.mark.parametrize("batch_size", [1, 2, 6], ids=["single", "paired", "whole"])
    def test_registered_schema_converts_later_values(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture, batch_size: int
    ) -> None:
        rows = [{_VALUE: 4}] * 7 + [{_VALUE: "5"}, {_VALUE: "x"}]

        actual = document_read(rows, batch_size).collect()

        assert_frame_equal(
            actual, pl.DataFrame({_VALUE: [4] * 7 + [5, None]}, schema={_VALUE: pl.Int64})
        )
        self._assert_refusals(CapturedLog(caplog), 1, 1)

    @pytest.mark.parametrize(
        ("dtype", "values", "expected", "path"),
        [
            pytest.param(
                make(StructType, fields=(make(StructField, name="amount", dtype=LoomDtype.INT64),)),
                [{"amount": "5"}, {"amount": "abc"}],
                [{"amount": 5}, {"amount": None}],
                "$.value.amount",
                id="struct",
            ),
            pytest.param(
                make(ListType, inner=LoomDtype.INT64),
                [[1, "5", None], [1, "abc", None]],
                [[1, 5, None], [1, None, None]],
                "$.value[1]",
                id="list",
            ),
        ],
    )
    def test_nested_scalar_refusal_names_its_path(
        self,
        document_read: DocumentRead,
        caplog: pytest.LogCaptureFixture,
        dtype: FrameType,
        values: list[object],
        expected: list[object],
        path: str,
    ) -> None:
        rows = [{_VALUE: value} for value in values]

        actual = document_read(rows, 2, {_VALUE: dtype}).collect()

        assert actual[_VALUE].to_list() == expected
        log = CapturedLog(caplog)
        self._assert_refusals(log, 1, 1)
        assert log.named(ETLEvent.SOURCE_ROW_FLAGGED)[0][ETLKey.ISSUES] == [f"{path}: refused str"]

    def test_clean_mixed_scalar_absence_and_null_are_silent(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        rows = [{_VALUE: 5}, {_VALUE: "5"}, {_VALUE: None}, {}]

        actual = document_read(rows, 4, {_VALUE: LoomDtype.INT64}).collect()

        assert actual[_VALUE].to_list() == [5, 5, None, None]
        log = CapturedLog(caplog)
        assert log.named(ETLEvent.SOURCE_ROW_FLAGGED) == []
        assert log.named(ETLEvent.SOURCE_CONFLICT_DEFERRED) == []
        assert not any(
            row[ETLKey.DRIFT] == SchemaDrift.TYPES_CONFLICTED
            for row in log.named(ETLEvent.SOURCE_SCHEMA_DRIFTED)
        )
        assert log.named(ETLEvent.SOURCE_READ_DEGRADED) == []
        assert [
            row[ETLKey.REFUSED_VALUES] for row in log.named(ETLEvent.SOURCE_READ_COMPLETED)
        ] == [0]

    def test_refused_count_includes_cells_and_rows_past_the_note_caps(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        rows = [{_VALUE: ["abc"] * 12}] + [{_VALUE: ["abc"]}] * 5

        document_read(rows, 6, {_VALUE: make(ListType, inner=LoomDtype.INT64)}).collect()

        log = CapturedLog(caplog)
        self._assert_refusals(log, 17, 5)
        assert log.named(ETLEvent.SOURCE_ROW_FLAGGED)[0][ETLKey.ISSUES] == [
            f"$.value[{index}]: refused str" for index in range(8)
        ]

    def test_shape_only_rows_leave_room_to_flag_a_refusal(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        schema = {
            _VALUE: LoomDtype.INT64,
            "list": make(ListType, inner=LoomDtype.INT64),
            "struct": make(
                StructType, fields=(make(StructField, name="a", dtype=LoomDtype.INT64),)
            ),
        }
        rows = [{_VALUE: 5, "extra": {}, "list": 1, "struct": {"a": 1, "extra": 2}}] * 5
        rows.append({_VALUE: "abc"})

        document_read(rows, 6, schema).collect()

        log = CapturedLog(caplog)
        self._assert_refusals(log, 1, 1)
        assert log.named(ETLEvent.SOURCE_ROW_FLAGGED)[0][ETLKey.ISSUES] == ["$.value: refused str"]
        assert log.named(ETLEvent.SOURCE_SUBFIELDS_DROPPED)

    def test_refusal_flags_take_priority_over_shape_notes(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        plan = _SchemaPlan.from_dtypes({_VALUE: pl.Int64})
        batch = [{_VALUE: 5, "extra": {}} for _ in range(5)] + [{_VALUE: "x"}]

        plan.canonicalize(batch, "orders", declared_schema={_VALUE: pl.Int64()})

        notes = CapturedLog(caplog).named(ETLEvent.SOURCE_ROW_FLAGGED)
        assert [row[ETLKey.ISSUES] for row in notes] == [
            ["$.value: refused str"],
            *([["$.extra: undeclared complex dict"]] * 4),
        ]

    def test_uncovered_scalar_types_do_not_emit_legacy_scalar_notes(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        schema = {
            "duration": make(DurationType, time_unit="us"),
            "binary": LoomDtype.BINARY,
            "categorical": make(CategoricalType),
            "enum": make(EnumType, categories=("low", "high")),
        }
        document_read([dict.fromkeys(schema, "x")], 1, schema).collect()

        self._assert_refusals(CapturedLog(caplog), 0, 0)

    def test_collect_again_keeps_drift_baseline_and_resets_refusal_count(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        rows = [{_VALUE: "abc"}, {_VALUE: 2, "new": 2}]
        lazy = document_read(rows, 1, {_VALUE: LoomDtype.INT64})

        for expected in (SchemaDrift.FIELDS_APPEARED, SchemaDrift.FIELDS_ABSENT):
            caplog.clear()
            lazy.collect()
            log = CapturedLog(caplog)
            self._assert_refusals(log, 1, 1)
            assert [row[ETLKey.DRIFT] for row in log.named(ETLEvent.SOURCE_SCHEMA_DRIFTED)] == [
                expected
            ]

    @pytest.mark.parametrize("batch_size", [1, 2], ids=["separate", "fallback"])
    @pytest.mark.parametrize(
        ("unit", "values", "ticks", "refused"),
        [
            pytest.param(
                "ns", [16725225600, 946684800], [None, 946684800000000000], 1, id="ns-overflow"
            ),
            pytest.param(
                "ns", [-9223372037, 946684800], [None, 946684800000000000], 1, id="ns-underflow"
            ),
            pytest.param(
                "ms",
                ["1969-12-31T23:59:59.999999Z", "2000-01-01T00:00:00Z"],
                [-1, 946684800000],
                0,
                id="ms-subtick-cut-to-unit",
            ),
            pytest.param(
                "ms",
                ["1969-12-31T23:59:59.9999999Z", "2000-01-01T00:00:00Z"],
                [-1, 946684800000],
                0,
                id="ms-sub-microsecond-text-cut-to-unit",
            ),
            pytest.param(
                "ns",
                ["2262-04-11T23:47:16.854775807Z", "2000-01-01T00:00:00Z"],
                [2**63 - 1, 946684800000000000],
                0,
                id="ns-max-tick-text",
            ),
            pytest.param(
                "ns",
                ["2262-04-11T23:47:16.854775808Z", "2000-01-01T00:00:00Z"],
                [None, 946684800000000000],
                1,
                id="ns-past-max-tick-text",
            ),
            pytest.param(
                "ns",
                ["2026-01-02T12:00:00.123456789Z", "2026-01-02t12:00:00.123456789Z"],
                [1767355200123456789, 1767355200123456789],
                0,
                id="ns-either-case-of-the-separator",
            ),
            pytest.param(
                "ms",
                ["1969-12-31T23:59:59.999Z", "2000-01-01T00:00:00Z"],
                [-1, 946684800000],
                0,
                id="ms-exact-negative",
            ),
        ],
    )
    def test_datetime_ticks_survive_both_frame_builders(
        self,
        document_read: DocumentRead,
        caplog: pytest.LogCaptureFixture,
        batch_size: int,
        unit: Literal["ms", "ns"],
        values: list[object],
        ticks: list[int | None],
        refused: int,
    ) -> None:
        schema = {
            _VALUE: make(DatetimeType, time_unit=unit, time_zone="UTC"),
            "bad": make(DurationType, time_unit="us"),
        }
        frame = document_read(
            [{_VALUE: values[0]}, {_VALUE: values[1], "bad": "x"}], batch_size, schema
        ).collect()

        assert frame[_VALUE].dtype == pl.Datetime(unit, "UTC")
        assert frame[_VALUE].cast(pl.Int64).to_list() == ticks
        log = CapturedLog(caplog)
        [fallback] = log.named(ETLEvent.SOURCE_FRAME_BUILD_FELL_BACK)
        value_type = "NoneType" if batch_size == 2 and ticks[0] is None else "int"
        assert f"$.value: {value_type}" in fallback[ETLKey.SHAPE]
        self._assert_refusals(log, refused, refused)

    @pytest.mark.parametrize(
        ("scan", "segments"),
        [
            pytest.param(lambda source: source, {None}, id="sequential"),
            pytest.param(lambda source: source.parallel_scan(2), {0, 1}, id="segmented"),
        ],
    )
    def test_scan_counts_each_refused_cell_once(
        self,
        caplog: pytest.LogCaptureFixture,
        scan: Callable[[FromDynamoDB], FromDynamoDB],
        segments: set[int | None],
    ) -> None:
        items = [
            {"id": {"N": "0"}, "a": {"S": "x"}, "b": {"S": "x"}},
            {"id": {"N": "1"}, "a": {"S": "5"}, "b": {"S": "x"}},
            {"id": {"N": "2"}, "a": {"N": "7"}, "b": {"N": "8"}},
            {"id": {"N": "3"}, "a": {"N": "2.5"}, "b": {"N": "9"}},
            {"id": {"N": "4"}, "a": {"N": "1" + "0" * 37}, "b": {"N": "-1E+125"}},
            {"id": {"N": "5"}, "exact": {"N": "12345678901234567890123456789012345678"}},
            {"id": {"N": "6"}, "exact": {"N": "9" * 38}},
        ]
        client = FakeDynamoDBClient(items)
        schema = (
            *(make(ColumnSchema, name=name, dtype=LoomDtype.INT64) for name in ("id", "a", "b")),
            make(ColumnSchema, name="exact", dtype=make(DecimalType, precision=38, scale=0)),
        )
        spec = scan(FromDynamoDB("orders").with_schema(schema).batch_size(1))._to_spec("orders")

        with caplog.at_level(logging.INFO):
            frame = DynamoDBSourceReader(client).read(spec, None).collect()

        assert {call.get("Segment") for call in client.scan_calls} == segments
        assert frame.sort("id").rows() == [
            (0, None, None, None),
            (1, 5, None, None),
            (2, 7, 8, None),
            (3, None, 9, None),
            (4, None, None, None),
            (5, None, None, Decimal("12345678901234567890123456789012345678")),
            (6, None, None, Decimal("9" * 38)),
        ]
        self._assert_refusals(CapturedLog(caplog), 6, 4)

    @pytest.mark.parametrize("document_read", ["mongo"], indirect=True, ids=["mongo-bson"])
    @pytest.mark.parametrize("batch_size", [1, 2, 6], ids=["single", "paired", "whole"])
    def test_midnight_is_evaluated_at_utc(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture, batch_size: int
    ) -> None:
        offset = timezone(timedelta(hours=2))
        rows = [
            {_VALUE: datetime(2026, 1, 2, 2, tzinfo=offset)},
            {_VALUE: datetime(2026, 1, 2, tzinfo=offset)},
            {_VALUE: datetime(2026, 1, 2, tzinfo=UTC)},
            {_VALUE: _NOON},
        ]

        actual = document_read(rows, batch_size, {_VALUE: LoomDtype.DATE}).collect()

        assert actual[_VALUE].to_list() == [_DATE, None, _DATE, None]
        self._assert_refusals(CapturedLog(caplog), 2, 2)

    def _assert_refusals(self, log: CapturedLog, count: int, flags: int) -> None:
        assert len(log.named(ETLEvent.SOURCE_ROW_FLAGGED)) == flags
        assert [row[ETLKey.REFUSED_VALUES] for row in log.named(ETLEvent.SOURCE_READ_DEGRADED)] == (
            [count] if count else []
        )
        assert [
            row[ETLKey.REFUSED_VALUES] for row in log.named(ETLEvent.SOURCE_READ_COMPLETED)
        ] == [count]
