"""Integration tests for ETLExecutor.run_step with PySpark + Delta I/O."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import msgspec
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from loom.core.observability.observability import Observability
from loom.etl import (
    ETLStep,
    Format,
    FromFile,
    FromTable,
    IntoFile,
    IntoTable,
    JsonMismatch,
    UnsupportedFormatError,
)
from loom.etl.compiler import ETLCompiler
from loom.etl.declarative._read_options import CsvReadOptions
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import FileSourceSpec
from loom.etl.declarative.target import SchemaMode
from loom.etl.declarative.target._file import FileSpec
from loom.etl.engines.spark._dtype import spark_to_frame_type
from loom.etl.executor import ETLExecutor
from loom.etl.lineage._records import EventName, RunStatus
from loom.etl.schema._schema import ColumnSchema, LoomDtype, SchemaNotFoundError
from loom.etl.storage._config import MissingTablePolicy
from loom.etl.testing import RecordingRunObserver
from tests.unit.etl.doubles import RunDateETLParams
from tests.unit.etl.engines.doubles import NoParams, table_path
from tests.unit.etl.models import Buyer

from .conftest import SparkSourceReader, SparkTargetWriter


class SparkDoubleAmountStep(ETLStep[NoParams]):
    orders: FromTable = FromTable("raw.orders")  # type: ignore[assignment]
    target = IntoTable("staging.orders").replace()

    def execute(self, params: NoParams, *, orders: DataFrame) -> DataFrame:  # type: ignore[override]
        return orders.withColumn("amount", F.col("amount") * 2)


class SparkPassThroughStep(ETLStep[NoParams]):
    events: FromTable = FromTable("raw.events")  # type: ignore[assignment]
    target = IntoTable("staging.events").replace()

    def execute(self, params: NoParams, *, events: DataFrame) -> DataFrame:  # type: ignore[override]
        return events


class SparkAppendStep(ETLStep[NoParams]):
    deltas: FromTable = FromTable("raw.deltas")  # type: ignore[assignment]
    target = IntoTable("staging.ledger").append()

    def execute(self, params: NoParams, *, deltas: DataFrame) -> DataFrame:  # type: ignore[override]
        return deltas


class _PayloadContract(msgspec.Struct, rename="camel"):
    store: str
    amount: float
    item_count: int


@dataclass(frozen=True)
class CountScenario:
    step_type: type[ETLStep[NoParams]]
    source_table: str
    source_rows: list[tuple[object, ...]]
    source_columns: list[str]
    target_table: str
    target_rows: list[tuple[object, ...]]
    target_columns: list[str]
    expected_count: int


def _read(spark: SparkSession, root: Path, ref: str) -> DataFrame:
    path = table_path(root, TableRef(ref))
    return spark.read.format("delta").load(str(path))


_RUN_2024 = RunDateETLParams(run_date=date(2024, 1, 1))
_KEYED = TableRef("staging.keyed")


class TestSparkPartialReplace:
    @pytest.mark.parametrize(
        ("declared", "partition_by", "schema", "keys"),
        [
            pytest.param(
                IntoTable(_KEYED).replace_by("k"), (), "k int, v int", (2023, 2024), id="by-int"
            ),
            pytest.param(
                IntoTable(_KEYED).replace_by("k"), (), "k int, v int", (2023, None), id="by-null"
            ),
            pytest.param(
                IntoTable(_KEYED).replace_partitions("k"),
                ("k",),
                "k int, v int",
                (2023, None),
                id="partitions-null",
            ),
            pytest.param(
                IntoTable(_KEYED).replace_by("k"),
                (),
                "k date, v int",
                (date(2024, 1, 1), date(2024, 1, 2)),
                id="by-date",
            ),
            pytest.param(
                IntoTable(_KEYED).replace_by("k"),
                (),
                "k timestamp, v int",
                (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 11, 30, 15, 123456)),
                id="by-timestamp",
            ),
            pytest.param(
                IntoTable(_KEYED).replace_partitions("k"),
                ("k",),
                "k date, v int",
                (date(2024, 1, 1), date(2024, 1, 2)),
                id="partitions-date",
            ),
            pytest.param(
                IntoTable(_KEYED).replace_partitions(values={"k": p.run_date.year}),
                ("k",),
                "k int, v int",
                (2023, 2024),
                id="partitions-values",
            ),
        ],
    )
    def test_a_partial_replace_overwrites_only_the_matching_rows(
        self,
        spark: SparkSession,
        spark_writer: SparkTargetWriter,
        spark_root: Path,
        declared: IntoTable,
        partition_by: tuple[str, ...],
        schema: str,
        keys: tuple[object, object],
    ) -> None:
        kept, replaced = keys
        seed = spark.createDataFrame([(kept, 10), (replaced, 20)], schema)
        seed.write.format("delta").partitionBy(*partition_by).save(
            str(table_path(spark_root, _KEYED))
        )
        frame = spark.createDataFrame([(replaced, 99)], schema)

        spark_writer.write(frame, declared._to_spec(), _RUN_2024)

        assert set(_read(spark, spark_root, _KEYED.ref).collect()) == {(kept, 10), (replaced, 99)}

    def test_a_second_upsert_updates_the_row_of_a_null_partition(
        self, spark: SparkSession, spark_root: Path
    ) -> None:
        writer = SparkTargetWriter(
            spark, spark_root, missing_table_policy=MissingTablePolicy.CREATE
        )
        spec = IntoTable(_KEYED).upsert(keys=("id",), partitions=("k",))._to_spec()
        writer.write(spark.createDataFrame([(1, None, 10)], "id int, k int, v int"), spec, None)

        writer.write(spark.createDataFrame([(1, None, 99)], "id int, k int, v int"), spec, None)

        assert _read(spark, spark_root, _KEYED.ref).collect() == [(1, None, 99)]


class TestSparkWriterFirstWrite:
    @pytest.mark.parametrize(
        ("declared", "partition_columns"),
        [
            pytest.param(
                IntoTable("staging.fresh").replace_partitions(
                    "year", schema_mode=SchemaMode.OVERWRITE
                ),
                ["year"],
                id="partitions",
            ),
            pytest.param(
                IntoTable("staging.fresh").replace_partitions(
                    values={"year": p.run_date.year}, schema_mode=SchemaMode.OVERWRITE
                ),
                ["year"],
                id="partitions-values",
            ),
            pytest.param(
                IntoTable("staging.fresh").replace_by("year", schema_mode=SchemaMode.OVERWRITE),
                [],
                id="by",
            ),
        ],
    )
    def test_a_first_partial_replace_creates_the_table_partitioned_by_its_physical_partitions(
        self,
        spark: SparkSession,
        spark_writer: SparkTargetWriter,
        spark_root: Path,
        declared: IntoTable,
        partition_columns: list[str],
    ) -> None:
        frame = spark.createDataFrame([(2024, 99.0)], ["year", "v"])

        spark_writer.write(frame, declared._to_spec(), _RUN_2024)

        path = table_path(spark_root, TableRef("staging.fresh"))
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0].asDict()
        assert detail["partitionColumns"] == partition_columns

    def test_writer_replace_partitions_refuses_an_unpartitioned_table(
        self,
        spark: SparkSession,
        spark_writer: SparkTargetWriter,
        spark_root: Path,
    ) -> None:
        frame = spark.createDataFrame([(2024, 99.0)], ["year", "v"])
        frame.write.format("delta").save(str(table_path(spark_root, TableRef("staging.flat"))))
        spec = IntoTable("staging.flat").replace_partitions("year")._to_spec()

        with pytest.raises(ValueError, match="partitioned by nothing but the write asked"):
            spark_writer.write(frame, spec, None)

    def test_writer_append_creates_table_on_first_write(
        self,
        spark: SparkSession,
        spark_root: Path,
    ) -> None:
        spark_writer = SparkTargetWriter(
            spark, spark_root, missing_table_policy=MissingTablePolicy.CREATE
        )
        frame = spark.createDataFrame([(1, 10.0)], ["id", "v"])
        spark_writer.append(frame, TableRef("staging.append_first"), None)

        path = table_path(spark_root, TableRef("staging.append_first"))
        assert spark.read.format("delta").load(str(path)).count() == 1

    def test_writer_append_first_write_requires_create_policy(
        self,
        spark: SparkSession,
        spark_writer: SparkTargetWriter,
    ) -> None:
        frame = spark.createDataFrame([(1, 10.0)], ["id", "v"])
        table_ref = TableRef("staging.append_first")
        with pytest.raises(SchemaNotFoundError, match="missing_table_policy='create'"):
            spark_writer.append(frame, table_ref, None)


class TestRunStepDataFlow:
    _COUNT_SCENARIOS = (
        CountScenario(
            step_type=SparkPassThroughStep,
            source_table="raw.events",
            source_rows=[(i, i * 10) for i in range(5)],
            source_columns=["ts", "val"],
            target_table="staging.events",
            target_rows=[(0, 0)],
            target_columns=["ts", "val"],
            expected_count=5,
        ),
        CountScenario(
            step_type=SparkAppendStep,
            source_table="raw.deltas",
            source_rows=[(1, 10), (2, 20)],
            source_columns=["id", "v"],
            target_table="staging.ledger",
            target_rows=[(0, 0)],
            target_columns=["id", "v"],
            expected_count=3,
        ),
    )

    @pytest.mark.parametrize("scenario", _COUNT_SCENARIOS)
    def test_run_step_writes_expected_row_count(
        self,
        scenario: CountScenario,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
        spark_root: Path,
    ) -> None:
        seed_spark_table(
            scenario.source_table,
            spark.createDataFrame(scenario.source_rows, scenario.source_columns),
        )
        seed_spark_table(
            scenario.target_table,
            spark.createDataFrame(scenario.target_rows, scenario.target_columns),
        )

        plan = ETLCompiler().compile_step(scenario.step_type)
        ETLExecutor(spark_reader, spark_writer).run_step(plan, NoParams())

        assert _read(spark, spark_root, scenario.target_table).count() == scenario.expected_count

    def test_run_step_replace_overwrites_and_applies_transform(
        self,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
        spark_root: Path,
    ) -> None:
        seed_spark_table(
            "raw.orders",
            spark.createDataFrame([(1, 10.0), (2, 20.0), (3, 30.0)], ["id", "amount"]),
        )
        seed_spark_table(
            "staging.orders",
            spark.createDataFrame([(99, 999.0)], ["id", "amount"]),
        )

        plan = ETLCompiler().compile_step(SparkDoubleAmountStep)
        ETLExecutor(spark_reader, spark_writer).run_step(plan, NoParams())

        rows = _read(spark, spark_root, "staging.orders").orderBy("id").collect()
        assert [row["id"] for row in rows] == [1, 2, 3]
        assert [row["amount"] for row in rows] == pytest.approx([20.0, 40.0, 60.0])


class TestRunStepEvents:
    def test_run_step_emits_success_events(
        self,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
    ) -> None:
        seed_spark_table(
            "raw.orders",
            spark.createDataFrame([(1, 1.0)], ["id", "amount"]),
        )
        seed_spark_table(
            "staging.orders",
            spark.createDataFrame([(0, 0.0)], ["id", "amount"]),
        )

        observer = RecordingRunObserver()
        plan = ETLCompiler().compile_step(SparkDoubleAmountStep)
        ETLExecutor(
            spark_reader,
            spark_writer,
            observability=Observability([observer]),
        ).run_step(plan, NoParams())

        assert observer.event_names == [EventName.STEP_START, EventName.STEP_END]
        assert observer.step_statuses == [RunStatus.SUCCESS]

    def test_run_step_emits_error_event_on_failure(self, spark_writer: SparkTargetWriter) -> None:
        class FailingReader:
            def read(self, spec: object, params: object) -> DataFrame:  # type: ignore[override]
                raise RuntimeError("spark read failure")

        observer = RecordingRunObserver()
        plan = ETLCompiler().compile_step(SparkDoubleAmountStep)

        executor = ETLExecutor(
            FailingReader(),
            spark_writer,
            observability=Observability([observer]),
        )
        params = NoParams()
        with pytest.raises(RuntimeError, match="spark read failure"):
            executor.run_step(plan, params)

        assert observer.step_statuses == [RunStatus.FAILED]


class TestRunStepContracts:
    def test_writer_raises_schema_not_found_without_registered_schema(
        self,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
    ) -> None:
        seed_spark_table(
            "raw.orders",
            spark.createDataFrame([(1, 1.0)], ["id", "amount"]),
        )

        plan = ETLCompiler().compile_step(SparkDoubleAmountStep)
        executor = ETLExecutor(spark_reader, spark_writer)
        params = NoParams()
        with pytest.raises(SchemaNotFoundError):
            executor.run_step(plan, params)

    def test_writer_overwrite_creates_table_on_first_write(
        self,
        spark: SparkSession,
        spark_root: Path,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
    ) -> None:
        seed_spark_table(
            "raw.orders",
            spark.createDataFrame([(1, 1.0)], ["id", "amount"]),
        )

        class OverwriteStep(ETLStep[NoParams]):
            orders: FromTable = FromTable("raw.orders")  # type: ignore[assignment]
            target = IntoTable("staging.new").replace(schema_mode=SchemaMode.OVERWRITE)

            def execute(self, params: NoParams, *, orders: DataFrame) -> DataFrame:  # type: ignore[override]
                return orders

        plan = ETLCompiler().compile_step(OverwriteStep)
        ETLExecutor(spark_reader, spark_writer).run_step(plan, NoParams())

        assert _read(spark, spark_root, "staging.new").count() == 1

    def test_seed_registers_correct_schema_in_catalog(
        self,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_root: Path,
    ) -> None:
        seed_spark_table(
            "raw.orders",
            spark.createDataFrame([(1, 1.0)], ["id", "amount"]),
        )

        fields = _read(spark, spark_root, "raw.orders").schema.fields
        assert fields[0].name == "id"
        assert spark_to_frame_type(fields[0].dataType) is LoomDtype.INT64
        assert fields[1].name == "amount"
        assert spark_to_frame_type(fields[1].dataType) is LoomDtype.FLOAT64

    def test_run_step_supports_csv_reporting_target(
        self,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
        tmp_path: Path,
    ) -> None:
        report_path = tmp_path / "report.csv"
        seed_spark_table(
            "raw.orders",
            spark.createDataFrame([(1, 10.0), (2, 20.0)], ["id", "amount"]),
        )

        class ReportStep(ETLStep[NoParams]):
            orders: FromTable = FromTable("raw.orders")  # type: ignore[assignment]
            target = IntoFile(str(report_path), format=Format.CSV)

            def execute(self, params: NoParams, *, orders: DataFrame) -> DataFrame:  # type: ignore[override]
                _ = params
                return orders.select("id", "amount")

        plan = ETLCompiler().compile_step(ReportStep)
        ETLExecutor(spark_reader, spark_writer).run_step(plan, NoParams())

        out = spark.read.option("header", "true").csv(str(report_path)).orderBy("id").collect()
        assert [row["id"] for row in out] == ["1", "2"]
        assert [float(row["amount"]) for row in out] == pytest.approx([10.0, 20.0])


class TestJsonDecodeFailure:
    def test_null_mode_tolerates_a_document_that_fails_in_strict_mode(
        self,
        spark: SparkSession,
        seed_spark_table: Callable[[str | TableRef, DataFrame], Path],
        spark_reader: SparkSourceReader,
    ) -> None:
        seed_spark_table(
            "raw.customers",
            spark.createDataFrame([('{"name": {"first": "Ada"}}',), ("not json",)], ["buyer"]),
        )
        source = FromTable("raw.customers").parse_json(
            "buyer", Buyer, on_mismatch=JsonMismatch.NULL
        )

        rows = spark_reader.read(source._to_spec("customers"), None).collect()

        assert sorted(row["buyer"]["name"] or "" for row in rows) == ["", '{"first":"Ada"}']


class TestSparkReaderWriterTypeGuards:
    def test_unified_components_support_file_specs(
        self,
        spark: SparkSession,
        tmp_path: Path,
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
    ) -> None:
        in_path = tmp_path / "in.csv"
        in_path.write_text("id;amount\n1;10.0\n2;20.0\n", encoding="utf-8")

        read_spec = FileSourceSpec(
            alias="data",
            path=str(in_path),
            format=Format.CSV,
            read_options=CsvReadOptions(separator=";"),
            schema=(ColumnSchema("amount", LoomDtype.FLOAT64),),
        )
        frame = spark_reader.read(read_spec, None)
        assert frame.count() == 2

        out_spec = FileSpec(path=str(tmp_path / "out.csv"), format=Format.CSV)
        spark_writer.write(frame, out_spec, None)

        out = spark.read.option("header", "true").csv(out_spec.path)
        assert out.count() == 2

    def test_unified_reader_rejects_unsupported_csv_skip_rows(
        self,
        spark_reader: SparkSourceReader,
        tmp_path: Path,
    ) -> None:
        read_spec = FileSourceSpec(
            alias="data",
            path=str(tmp_path / "data.csv"),
            format=Format.CSV,
            read_options=CsvReadOptions(skip_rows=1),
        )
        with pytest.raises(ValueError, match="skip_rows"):
            spark_reader.read(read_spec, None)

    def test_unified_reader_parses_json_string_column_from_json_file(
        self,
        spark_reader: SparkSourceReader,
        tmp_path: Path,
    ) -> None:
        source_path = tmp_path / "events.json"
        source_path.write_text(
            '{"event_id":1,"payload":"{\\"store\\":\\"es\\",\\"amount\\":10.0,\\"itemCount\\":2}"}\n'
            '{"event_id":2,"payload":"{\\"store\\":\\"uk\\",\\"amount\\":7.5,\\"itemCount\\":1}"}\n',
            encoding="utf-8",
        )

        spec = (
            FromFile(str(source_path), format=Format.JSON)
            .parse_json("payload", _PayloadContract)
            ._to_spec("events")
        )
        result = spark_reader.read(spec, None).orderBy("event_id").collect()

        assert [row["payload"]["store"] for row in result] == ["es", "uk"]
        assert [row["payload"]["itemCount"] for row in result] == [2, 1]
        assert [row["payload"]["amount"] for row in result] == pytest.approx([10.0, 7.5])

    def test_unified_components_reject_xlsx_without_plugin(
        self,
        spark: SparkSession,
        spark_reader: SparkSourceReader,
        spark_writer: SparkTargetWriter,
        tmp_path: Path,
    ) -> None:
        input_path = tmp_path / "data.xlsx"
        output_path = tmp_path / "out.xlsx"
        read_spec = FileSourceSpec(alias="data", path=str(input_path), format=Format.XLSX)
        with pytest.raises(UnsupportedFormatError, match="Unsupported format: xlsx"):
            spark_reader.read(read_spec, None)

        write_spec = FileSpec(path=str(output_path), format=Format.XLSX)
        frame = spark.createDataFrame([(1,)], ["id"])
        with pytest.raises(UnsupportedFormatError, match="Unsupported format: xlsx"):
            spark_writer.write(frame, write_spec, None)
