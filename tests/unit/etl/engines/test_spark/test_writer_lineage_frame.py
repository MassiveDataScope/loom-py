"""Tests for SparkTargetWriter.build_lineage_frame execution-record conversion."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from loom.core.model.redaction import Dsn
from loom.etl.engines.spark._writer import SparkTargetWriter
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage._records import (
    EventName,
    RunStatus,
    StepRunRecord,
)
from loom.etl.lineage.sinks import TableLineageStore
from loom.etl.runner._engines import EtlEngines
from loom.etl.schema import SchemaNotFoundError
from loom.etl.storage import MissingTablePolicy, StorageConfig
from tests.unit.etl.doubles import lake


class _FakeSpark:
    def __init__(self) -> None:
        self.calls: list[tuple[list[dict[str, Any]], T.StructType]] = []
        self.createDataFrame = self.create_data_frame  # NOSONAR

    def create_data_frame(self, rows: list[dict[str, Any]], schema: T.StructType) -> object:
        self.calls.append((rows, schema))
        return {"rows": rows, "schema": schema}


def _record() -> StepRunRecord:
    return StepRunRecord(
        event=EventName.STEP_END,
        run_id="run-1",
        attempt_id="attempt-1",
        attempt=1,
        step_run_id="step-1",
        step="MyStep",
        started_at=datetime.now(tz=UTC),
        status=RunStatus.SUCCESS,
        duration_ms=17,
    )


class TestSparkLineageFrame:
    def test_build_lineage_frame_uses_spark_create_dataframe(self, tmp_path: Path) -> None:
        spark = _FakeSpark()
        writer = SparkTargetWriter(cast(Any, spark), lake(tmp_path))
        frame = writer.build_lineage_frame([_record()])
        assert isinstance(frame, dict)
        assert "rows" in frame
        assert "schema" in frame
        assert len(spark.calls) == 1
        rows, schema = next(iter(spark.calls))
        assert rows[0]["status"] == "success"
        assert "event" not in rows[0]
        assert [field.name for field in schema.fields] == [
            column.name for column in StepRunRecord.schema
        ]


class TestSparkLineageStore:
    def test_the_error_policy_refuses_to_create_a_missing_lineage_table(
        self, spark: SparkSession, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        storage = StorageConfig(missing_table_policy=MissingTablePolicy.ERROR)
        lineage = LineageConfig(enabled=True, root=Dsn(str(tmp_path / "runs")))
        store = TableLineageStore(
            etl_engines.load("spark").for_run(storage, spark).lineage_writer(lineage)
        )

        with pytest.raises(SchemaNotFoundError):
            store.write_record(_record())

    def test_a_table_written_by_loom_11_takes_the_new_columns_and_keeps_its_rows(
        self, spark: SparkSession, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        record = _record()
        table = str(tmp_path / "runs" / "step_runs")
        new = {"attempt_id", "run_key"}
        old_schema = ", ".join(
            f"{column} {kind}"
            for column, kind in (
                ("run_id", "string"),
                ("correlation_id", "string"),
                ("attempt", "bigint"),
                ("step_run_id", "string"),
                ("step", "string"),
                ("started_at", "timestamp"),
                ("status", "string"),
                ("duration_ms", "bigint"),
                ("process_run_id", "string"),
                ("error_type", "string"),
                ("error_code", "string"),
            )
        )
        old = {k: v for k, v in record.to_row().items() if k not in new}
        spark.createDataFrame(
            [{**old, "correlation_id": "orders-2023-12-31"}], old_schema
        ).write.format("delta").save(table)
        storage = StorageConfig(missing_table_policy=MissingTablePolicy.ERROR)
        lineage = LineageConfig(enabled=True, root=Dsn(str(tmp_path / "runs")))

        TableLineageStore(
            etl_engines.load("spark").for_run(storage, spark).lineage_writer(lineage)
        ).write_record(record)

        rows = spark.read.format("delta").load(table).select("correlation_id", "attempt_id")
        assert {tuple(row) for row in rows.collect()} == {
            ("orders-2023-12-31", None),
            (None, "attempt-1"),
        }
