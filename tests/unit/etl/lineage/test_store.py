"""Tests for the ETL lineage table store."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import polars as pl
import pytest
from deltalake import write_deltalake

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._records import EventName, PipelineRunRecord, RunStatus
from loom.etl.lineage.sinks import LineageStore
from loom.etl.lineage.sinks._table import TableLineageStore
from loom.etl.schema import SchemaNotFoundError
from loom.etl.storage import (
    MissingTablePolicy,
)

_RECORD = PipelineRunRecord(
    event=EventName.PIPELINE_END,
    run_id="run-1",
    attempt_id="attempt-1",
    run_key="orders-2024-01-01",
    attempt=1,
    pipeline="DailyPipeline",
    started_at=datetime(2024, 1, 1, tzinfo=UTC),
    status=RunStatus.SUCCESS,
    duration_ms=1,
)


@dataclass(frozen=True)
class _UnknownRecord:
    value: str = "x"


class _RecordingWriter:
    def __init__(self) -> None:
        self.calls: list[tuple[object, TableRef]] = []

    def write_record(self, record: object, ref: TableRef) -> None:
        self.calls.append((record, ref))


class TestTableLineageStore:
    def test_table_lineage_store_prefixes_database_and_forwards_records(self) -> None:
        writer = _RecordingWriter()
        store = TableLineageStore(writer, database="ops")

        store.write_record(_RECORD)

        assert writer.calls == [(_RECORD, TableRef("ops.pipeline_runs"))]

    def test_table_lineage_store_uses_table_name_without_database(self) -> None:
        writer = _RecordingWriter()
        store = TableLineageStore(writer)

        store.write_record(_RECORD)

        assert writer.calls == [(_RECORD, TableRef("pipeline_runs"))]

    def test_table_lineage_store_rejects_unknown_record_types(self) -> None:
        writer = _RecordingWriter()
        store = TableLineageStore(writer)

        record = cast(Any, _UnknownRecord())
        with pytest.raises(TypeError, match="unrecognised record type"):
            store.write_record(record)


class TestPolarsLineageStore:
    def test_lineage_is_written_under_its_own_root_not_the_table_default(
        self, tmp_path: Path, polars_lineage_store: Callable[[MissingTablePolicy], LineageStore]
    ) -> None:
        polars_lineage_store(MissingTablePolicy.CREATE).write_record(_RECORD)

        assert [path.name for path in tmp_path.iterdir()] == ["runs"]

    def test_a_row_is_read_back_with_the_types_of_its_record(
        self, tmp_path: Path, polars_lineage_store: Callable[[MissingTablePolicy], LineageStore]
    ) -> None:
        polars_lineage_store(MissingTablePolicy.CREATE).write_record(_RECORD)

        table = pl.read_delta(str(tmp_path / "runs" / "pipeline_runs"))
        started_at = datetime(2024, 1, 1, tzinfo=UTC)
        assert (list(table.schema.items()), table.rows()) == (
            [
                ("run_id", pl.String),
                ("attempt_id", pl.String),
                ("attempt", pl.Int64),
                ("run_key", pl.String),
                ("started_at", pl.Datetime("us", "UTC")),
                ("status", pl.String),
                ("duration_ms", pl.Int64),
                ("error_type", pl.String),
                ("error_code", pl.String),
                ("pipeline", pl.String),
            ],
            [
                ("run-1", "attempt-1", 1, "orders-2024-01-01", started_at)
                + ("success", 1, None, None, "DailyPipeline")
            ],
        )

    def test_a_table_written_by_loom_11_takes_the_new_columns_and_keeps_its_rows(
        self, tmp_path: Path, polars_lineage_store: Callable[[MissingTablePolicy], LineageStore]
    ) -> None:
        table = str(tmp_path / "runs" / "pipeline_runs")
        old = {k: v for k, v in _RECORD.to_row().items() if k not in {"attempt_id", "run_key"}}
        write_deltalake(
            table,
            pl.DataFrame(
                [{**old, "correlation_id": "orders-2023-12-31"}],
                schema_overrides={"error_type": pl.String, "error_code": pl.String},
            ),
        )

        polars_lineage_store(MissingTablePolicy.ERROR).write_record(_RECORD)

        rows = pl.read_delta(table).select("correlation_id", "run_key", "attempt_id").rows()
        assert sorted(rows, key=str) == [
            ("orders-2023-12-31", None, None),
            (None, "orders-2024-01-01", "attempt-1"),
        ]

    def test_the_error_policy_refuses_to_create_a_missing_lineage_table(
        self, polars_lineage_store: Callable[[MissingTablePolicy], LineageStore]
    ) -> None:
        store = polars_lineage_store(MissingTablePolicy.ERROR)

        with pytest.raises(SchemaNotFoundError):
            store.write_record(_RECORD)
