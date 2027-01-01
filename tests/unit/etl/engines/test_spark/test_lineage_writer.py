"""Tests for the lineage rows the Spark writer persists."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from loom.core.model.redaction import Dsn
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage._records import StepRunRecord
from loom.etl.lineage.sinks import TableLineageStore
from loom.etl.ports._engines import ETLEngines
from loom.etl.schema import SchemaNotFoundError
from loom.etl.storage import MissingTablePolicy, StorageConfig


class TestSparkLineageStore:
    def test_a_row_is_read_back_with_the_types_of_its_record(
        self,
        spark: SparkSession,
        tmp_path: Path,
        etl_engines: ETLEngines,
        record: StepRunRecord,
    ) -> None:
        storage = StorageConfig(missing_table_policy=MissingTablePolicy.CREATE)
        lineage = LineageConfig(enabled=True, root=Dsn(str(tmp_path / "runs")))

        TableLineageStore(
            etl_engines.load("spark").for_run(storage, spark).lineage_writer(lineage)
        ).write_record(record)

        table = spark.read.format("delta").load(str(tmp_path / "runs" / "step_runs"))
        assert (table.dtypes, [row.status for row in table.collect()]) == (
            [
                ("run_id", "string"),
                ("attempt_id", "string"),
                ("attempt", "bigint"),
                ("run_key", "string"),
                ("started_at", "timestamp"),
                ("status", "string"),
                ("duration_ms", "bigint"),
                ("error_type", "string"),
                ("error_code", "string"),
                ("step_run_id", "string"),
                ("step", "string"),
                ("process_run_id", "string"),
            ],
            ["success"],
        )

    def test_the_error_policy_refuses_to_create_a_missing_lineage_table(
        self,
        spark: SparkSession,
        tmp_path: Path,
        etl_engines: ETLEngines,
        record: StepRunRecord,
    ) -> None:
        storage = StorageConfig(missing_table_policy=MissingTablePolicy.ERROR)
        lineage = LineageConfig(enabled=True, root=Dsn(str(tmp_path / "runs")))
        store = TableLineageStore(
            etl_engines.load("spark").for_run(storage, spark).lineage_writer(lineage)
        )

        with pytest.raises(SchemaNotFoundError):
            store.write_record(record)

    def test_a_table_written_by_loom_11_takes_the_new_columns_and_keeps_its_rows(
        self,
        spark: SparkSession,
        tmp_path: Path,
        etl_engines: ETLEngines,
        record: StepRunRecord,
    ) -> None:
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
