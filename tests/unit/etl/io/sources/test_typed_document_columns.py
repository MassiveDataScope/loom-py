"""Pin per-value readings through both document source readers."""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, time, timedelta, timezone
from typing import TYPE_CHECKING, Any

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from loom.etl.event import EtlEvent, EtlKey, SchemaDrift
from loom.etl.io.sources._mongo_batch import MongoBatchProcessor
from loom.etl.schema._schema import (
    DatetimeType,
    FrameType,
    ListType,
    LoomDtype,
    StructField,
    StructType,
)
from loom.testing import make
from tests.helpers.loggers import CapturedLog

if TYPE_CHECKING:
    from tests.unit.etl.io.sources._doubles import DocumentRead

_VALUE = "value"
_REFUSED = "loom.etl.refused_values"
_DATE = date(2026, 1, 2)
_NOON = datetime(2026, 1, 2, 12, tzinfo=UTC)
_NOON_Z = "2026-01-02T12:00:00Z"
_NOON_NAIVE = "2026-01-02T12:00:00"
_ZONED = make(DatetimeType, time_unit="us", time_zone="UTC")
_NAIVE = make(DatetimeType, time_unit="us", time_zone=None)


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

        with caplog.at_level(logging.INFO):
            actual = document_read(rows, batch_size, dtype=dtype)

        assert_frame_equal(actual, pl.DataFrame({_VALUE: expected}, schema={_VALUE: polars_dtype}))
        self._assert_refusals(CapturedLog(caplog), refused, refused)

    @pytest.mark.parametrize("document_read", ["mongo"], indirect=True)
    def test_mongo_datetimes_survive_a_kind_conflict(self, document_read: DocumentRead) -> None:
        rows = [{_VALUE: _NOON}] * 3 + [{_VALUE: _NOON_Z}]

        actual = document_read(rows, 4, dtype=_ZONED)

        assert actual[_VALUE].to_list() == [_NOON] * 4

    @pytest.mark.usefixtures("non_utc_process_timezone")
    @pytest.mark.parametrize("batch_size", [1, 2, 6], ids=["single", "paired", "whole"])
    @pytest.mark.parametrize(
        ("dtype", "polars_dtype", "expected"),
        [
            pytest.param(_NAIVE, pl.Datetime("us"), datetime(2026, 1, 2, 12), id="naive"),
            pytest.param(_ZONED, pl.Datetime("us", "UTC"), _NOON, id="utc"),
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

        actual = document_read(rows, batch_size, dtype=dtype)

        assert_frame_equal(
            actual, pl.DataFrame({_VALUE: [expected] * 4}, schema={_VALUE: polars_dtype})
        )

    @pytest.mark.parametrize(
        ("dtype", "expected"),
        [
            pytest.param(pl.Datetime("us"), [_NOON_NAIVE] * 2, id="naive"),
            pytest.param(pl.Datetime("us", "UTC"), ["2026-01-02T12:00:00+00:00"] * 2, id="utc"),
        ],
    )
    def test_datetime_awareness_is_homogeneous_before_frame_construction(
        self, dtype: pl.DataType, expected: list[str]
    ) -> None:
        processor = MongoBatchProcessor(schema_str_fields=frozenset())
        rows: list[dict[str, Any]] = [{_VALUE: _NOON_NAIVE}, {_VALUE: "2026-01-02T14:00:00+02:00"}]

        processor.build_frame(rows, {_VALUE: dtype})

        assert [row[_VALUE].isoformat() for row in rows] == expected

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

        with caplog.at_level(logging.INFO):
            actual = document_read(rows, 1, dtype=dtype)

        assert_frame_equal(
            actual, pl.DataFrame({_VALUE: [expected]}, schema={_VALUE: polars_dtype})
        )
        log = CapturedLog(caplog)
        assert [row[_REFUSED] for row in log.named(EtlEvent.SOURCE_READ_COMPLETED)] == [
            int(expected is None)
        ]

    @pytest.mark.parametrize("batch_size", [1, 2, 6], ids=["single", "paired", "whole"])
    def test_registered_schema_converts_later_values(
        self, document_read: DocumentRead, batch_size: int
    ) -> None:
        rows = [{_VALUE: 4}] * batch_size + [{_VALUE: 4}, {_VALUE: "5"}, {_VALUE: "x"}]

        actual = document_read(rows, batch_size).tail(3)

        assert_frame_equal(actual, pl.DataFrame({_VALUE: [4, 5, None]}, schema={_VALUE: pl.Int64}))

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

        with caplog.at_level(logging.INFO):
            actual = document_read(rows, 2, dtype=dtype)

        assert actual[_VALUE].to_list() == expected
        log = CapturedLog(caplog)
        self._assert_refusals(log, 1, 1)
        assert log.named(EtlEvent.SOURCE_ROW_FLAGGED)[0][EtlKey.ISSUES] == [f"{path}: refused str"]

    def test_clean_mixed_scalar_absence_and_null_are_silent(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        rows = [{_VALUE: 5}, {_VALUE: "5"}, {_VALUE: None}, {}]

        with caplog.at_level(logging.INFO):
            actual = document_read(rows, 4, dtype=LoomDtype.INT64)

        assert actual[_VALUE].to_list() == [5, 5, None, None]
        log = CapturedLog(caplog)
        assert log.named(EtlEvent.SOURCE_ROW_FLAGGED) == []
        assert log.named(EtlEvent.SOURCE_CONFLICT_DEFERRED) == []
        assert not any(
            row[EtlKey.DRIFT] == SchemaDrift.TYPES_CONFLICTED
            for row in log.named(EtlEvent.SOURCE_SCHEMA_DRIFTED)
        )
        assert log.named(EtlEvent.SOURCE_READ_DEGRADED) == []
        assert [row[_REFUSED] for row in log.named(EtlEvent.SOURCE_READ_COMPLETED)] == [0]

    def test_refused_count_includes_rows_past_the_flag_cap(
        self, document_read: DocumentRead, caplog: pytest.LogCaptureFixture
    ) -> None:
        rows = [{_VALUE: "abc"}] * 7

        with caplog.at_level(logging.INFO):
            document_read(rows, 7, dtype=LoomDtype.INT64)

        self._assert_refusals(CapturedLog(caplog), 7, 5)

    @pytest.mark.parametrize("document_read", ["mongo"], indirect=True)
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

        with caplog.at_level(logging.INFO):
            actual = document_read(rows, batch_size, dtype=LoomDtype.DATE)

        assert actual[_VALUE].to_list() == [_DATE, None, _DATE, None]
        self._assert_refusals(CapturedLog(caplog), 2, 2)

    def _assert_refusals(self, log: CapturedLog, count: int, flags: int) -> None:
        assert len(log.named(EtlEvent.SOURCE_ROW_FLAGGED)) == flags
        assert [row[_REFUSED] for row in log.named(EtlEvent.SOURCE_READ_DEGRADED)] == [count]
        assert [row[_REFUSED] for row in log.named(EtlEvent.SOURCE_READ_COMPLETED)] == [count]
