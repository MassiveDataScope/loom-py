"""Tests for the ClickHouse source reader."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from uuid import uuid4

import polars as pl
import pyarrow as pa
import pytest

from loom.core.errors import InvalidType
from loom.etl.declarative.expr import col
from loom.etl.declarative.source import FromClickHouse
from loom.etl.engines.polars.sources._clickhouse import ClickHouseSourceReader
from loom.etl.schema._schema import ColumnSchema, LoomDtype
from loom.testing import make
from tests.helpers.loggers import CapturedLog

_ARROW_SUFFIX = ".arrow"
_TEMP_MARKER = "loom-clickhouse-"


class _Color(str, Enum):  # noqa: UP042
    RED = "red"


@dataclass(frozen=True)
class _Params:
    updated_at_from: datetime


class _FakeArrowClient:
    def __init__(self, table: pa.Table) -> None:
        self.table = table
        self.queries: list[tuple[str, dict[str, object] | None]] = []

    def query_arrow(self, query: str, *, parameters: dict[str, object] | None = None) -> pa.Table:
        self.queries.append((query, parameters))
        return self.table


class TestClickHouseReaderArrowPath:
    def test_binds_string_with_backslash_and_quote(self) -> None:
        client = _FakeArrowClient(pa.table({"display name": ["example"]}))
        value = "backslash\\'quote"
        spec = FromClickHouse("events").where(col("display name") == value)._to_spec("events")

        ClickHouseSourceReader(client=client).read(spec, None)

        assert client.queries == [
            ("SELECT * FROM `events` WHERE (`display name` = {p0:String})", {"p0": value})
        ]

    @pytest.mark.parametrize(
        ("value", "bound"),
        [
            (Decimal("9007199254740993"), ("Int64", 9007199254740993)),
            (Decimal("Infinity"), ("Float64", Decimal("Infinity"))),
        ],
        ids=["integral-stays-exact", "infinity-is-a-float"],
    )
    def test_binds_a_decimal_by_its_kind(self, value: Decimal, bound: tuple[str, object]) -> None:
        client = _FakeArrowClient(pa.table({"id": [1]}))
        spec = FromClickHouse("e").where(col("id") == value)._to_spec("e")

        ClickHouseSourceReader(client=client).read(spec, None)

        assert client.queries == [
            (f"SELECT * FROM `e` WHERE (`id` = {{p0:{bound[0]}}})", {"p0": bound[1]})
        ]

    def test_binds_a_str_enum_by_its_value(self) -> None:
        client = _FakeArrowClient(pa.table({"id": [1]}))
        spec = FromClickHouse("e").where(col("c") == _Color.RED)._to_spec("e")

        ClickHouseSourceReader(client=client).read(spec, None)

        assert client.queries[0][1] == {"p0": "red"}

    def test_refuses_a_value_with_no_clickhouse_type(self) -> None:
        spec = FromClickHouse("e").where(col("id") == uuid4())._to_spec("e")
        reader = ClickHouseSourceReader(client=_FakeArrowClient(pa.table({})))

        with pytest.raises(InvalidType, match="UUID"):
            reader.read(spec, None)

    def test_builds_query_and_applies_schema(self) -> None:
        table = pa.table({"id": ["1"], "amount": [1]})
        client = _FakeArrowClient(table)
        reader = ClickHouseSourceReader(client=client)

        spec = (
            FromClickHouse("analytics.cdc_events")
            .where(col("year") == 2024)
            .columns("id", "amount")
            .with_schema(
                (
                    make(ColumnSchema, name="id", dtype=LoomDtype.INT64, nullable=False),
                    make(ColumnSchema, name="amount", dtype=LoomDtype.FLOAT64),
                )
            )
            .distinct()
            ._to_spec("events")
        )

        result = reader.read(spec, object()).collect()

        assert client.queries == [
            (
                "SELECT DISTINCT `id`, `amount` FROM `analytics`.`cdc_events`"
                " WHERE (`year` = {p0:Int64})",
                {"p0": 2024},
            )
        ]
        assert result.schema == {"id": pl.Int64, "amount": pl.Float64}
        assert result["id"].to_list() == [1]
        assert result["amount"].to_list() == [1.0]

    def test_casts_only_the_selected_columns_of_a_wider_schema(self) -> None:
        client = _FakeArrowClient(pa.table({"id": ["1"]}))
        spec = (
            FromClickHouse("analytics.cdc_events")
            .columns("id")
            .with_schema(
                (
                    make(ColumnSchema, name="id", dtype=LoomDtype.INT64),
                    make(ColumnSchema, name="amount", dtype=LoomDtype.FLOAT64),
                )
            )
            .unbounded()
            ._to_spec("events")
        )

        result = ClickHouseSourceReader(client=client).read(spec, object()).collect()

        assert result.schema == {"id": pl.Int64}

    def test_binds_datetime_predicates_at_the_utc_cutoff(self) -> None:
        table = pa.table({"id": ["1"]})
        client = _FakeArrowClient(table)
        reader = ClickHouseSourceReader(client=client)

        spec = (
            FromClickHouse("analytics.cdc_events")
            .where(
                col("source_time")
                >= make(
                    _Params,
                    updated_at_from=datetime(
                        2026, 5, 25, 2, microsecond=123456, tzinfo=timezone(timedelta(hours=2))
                    ),
                ).updated_at_from
            )
            .unbounded()
            ._to_spec("events")
        )

        reader.read(spec, object()).collect()

        assert client.queries == [
            (
                "SELECT * FROM `analytics`.`cdc_events`"
                " WHERE (`source_time` >= {p0:DateTime64(3, 'UTC')})",
                {"p0": "2026-05-25 00:00:00.000"},
            )
        ]

    def test_renders_none_as_null_in_predicate(self) -> None:
        client = _FakeArrowClient(pa.table({"deleted_at": [None]}))
        reader = ClickHouseSourceReader(client=client)
        spec = FromClickHouse("events").where(col("deleted_at").isin((None,)))._to_spec("events")

        reader.read(spec, object())

        assert client.queries == [("SELECT * FROM `events` WHERE (`deleted_at` IN (NULL))", None)]

    def test_the_query_record_carries_no_predicate_value(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        reader = ClickHouseSourceReader(client=_FakeArrowClient(pa.table({"id": ["1"]})))
        spec = FromClickHouse("analytics.events").where(col("tenant") == "acme-42").unbounded()

        reader.read(spec._to_spec("events"), object()).collect()

        assert "acme-42" not in CapturedLog(caplog).rendered_text

    def test_select_star_when_no_columns(self) -> None:
        table = pa.table({"x": [1], "y": [2]})
        client = _FakeArrowClient(table)
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        result = ClickHouseSourceReader(client=client).read(spec, None).collect()

        assert "SELECT * FROM" in client.queries[0][0]
        assert result.columns == ["x", "y"]

    def test_no_schema_returns_frame_as_is(self) -> None:
        table = pa.table({"val": [42]})
        client = _FakeArrowClient(table)
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        result = ClickHouseSourceReader(client=client).read(spec, None).collect()

        assert result["val"].to_list() == [42]
        assert result["val"].dtype == pl.Int64


class TestClickHouseReaderClientInit:
    def test_unknown_client_interface_raises(self) -> None:
        class _BadClient:
            pass

        reader = ClickHouseSourceReader(client=_BadClient())
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        with pytest.raises(TypeError, match="query_arrow"):
            reader.read(spec, None)


# ---------------------------------------------------------------------------
# Streaming path: spool query_arrow_stream() to IPC and scan it lazily
# ---------------------------------------------------------------------------


class _StreamContext:
    """Minimal ``with``-able / iterable stand-in for clickhouse-connect's StreamContext."""

    def __init__(self, batches: list[pa.Table]) -> None:
        self._batches = batches
        self._iter: object | None = None

    def __enter__(self) -> _StreamContext:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def __iter__(self) -> _StreamContext:
        if self._iter is None:
            self._iter = iter(self._batches)
        return self

    def __next__(self) -> pa.Table:
        if self._iter is None:
            self._iter = iter(self._batches)
        return next(self._iter)  # type: ignore[arg-type]


class _FakeStreamingClient:
    def __init__(self, batches: list[pa.Table]) -> None:
        self._batches = batches
        self.queries: list[str] = []

    def query_arrow_stream(self, query: str) -> _StreamContext:
        self.queries.append(query)
        return _StreamContext(self._batches)

    # Provide query_arrow as well so the empty-stream fallback is testable.
    def query_arrow(self, query: str) -> pa.Table:
        self.queries.append(query)
        if not self._batches:
            return pa.table({"id": pa.array([], type=pa.int64())})
        return self._batches[0]


class TestClickHouseReaderStreamingPath:
    @staticmethod
    def _extract_arrow_path(plan: str) -> str | None:
        for raw_token in plan.split():
            token = raw_token.strip("\"'[]")
            if _TEMP_MARKER in token and token.endswith(_ARROW_SUFFIX) and token.startswith("/"):
                return token
        return None

    def test_read_streaming_spools_batches_to_ipc(self) -> None:
        batches = [
            pa.table({"id": [1, 2]}),
            pa.table({"id": [3, 4]}),
            pa.table({"id": [5]}),
        ]
        client = _FakeStreamingClient(batches)
        reader = ClickHouseSourceReader(client=client)
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        lazy = reader.read_streaming(spec, None)
        result = lazy.collect(engine="streaming")

        assert client.queries == ["SELECT * FROM `t`"]
        assert result["id"].to_list() == [1, 2, 3, 4, 5]

    def test_read_streaming_empty_stream_falls_back_to_query_arrow(self) -> None:
        client = _FakeStreamingClient(batches=[])
        reader = ClickHouseSourceReader(client=client)
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        result = reader.read_streaming(spec, None).collect()

        # First call is query_arrow_stream (empty), second is the query_arrow fallback.
        assert len(client.queries) == 2
        assert result["id"].to_list() == []

    def test_read_streaming_writes_ipc_file_format_not_stream(self) -> None:
        # Regression: pl.scan_ipc expects the Arrow IPC *File* format (with
        # footer), not the streaming format. Using pa.ipc.new_stream produced
        # a footer-less artifact that failed downstream with InvalidFooter.
        batches = [pa.table({"id": [1, 2, 3]})]
        client = _FakeStreamingClient(batches)
        reader = ClickHouseSourceReader(client=client)
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        lazy = reader.read_streaming(spec, None)
        # Resolve the backing file path from the LazyFrame plan and assert it
        # is a valid Arrow IPC File (has footer) and not a bare IPC Stream.
        plan = lazy.explain()
        path = self._extract_arrow_path(plan)
        assert path is not None, f"Could not find IPC path in plan: {plan}"

        # File format must open successfully.
        with pa.OSFile(path, "rb") as source:
            reader_file = pa.ipc.open_file(source)
            assert reader_file.num_record_batches >= 1

        # Stream format open should fail on a File-format artifact (the
        # leading bytes are 'ARROW1' magic, not a stream schema message).
        with pa.OSFile(path, "rb") as source, pytest.raises(pa.ArrowInvalid):
            pa.ipc.open_stream(source)

    def test_read_streaming_requires_query_arrow_stream(self) -> None:
        class _NoStreamClient:
            def query_arrow(self, query: str) -> pa.Table:
                return pa.table({"x": [1]})

        reader = ClickHouseSourceReader(client=_NoStreamClient())
        spec = FromClickHouse("t").unbounded()._to_spec("t")

        with pytest.raises(TypeError, match="query_arrow_stream"):
            reader.read_streaming(spec, None)
