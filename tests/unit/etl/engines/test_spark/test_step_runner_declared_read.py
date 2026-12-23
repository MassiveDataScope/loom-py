"""Regression tests for the declared read applied to Spark runner seeds."""

from __future__ import annotations

import re
from collections.abc import Callable

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession

from loom.core.errors import InvalidValue
from loom.etl.declarative import Format
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.source import FromFile, FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.engines.spark._declared_read import SparkDeclaredRead
from loom.etl.pipeline import ETLParams, ETLStep
from loom.etl.schema import ColumnSchema, LoomDtype
from loom.etl.testing.spark import SparkStepRunner
from loom.testing import make
from tests.unit.etl.models import Buyer


class _ReadParams(ETLParams):
    minimum: int
    nested: Buyer | None = None


_BUYER_TEXT = (make(ColumnSchema, name="buyer", dtype=LoomDtype.UTF8),)
_TABLE = (
    FromTable("raw.orders")
    .where(col("gate") >= p.minimum)
    .columns("buyer")
    .with_schema(_BUYER_TEXT)
    .parse_json("buyer", Buyer)
)
_FILE = (
    FromFile("orders.parquet", format=Format.PARQUET)
    .columns("buyer")
    .with_schema(_BUYER_TEXT)
    .parse_json("buyer", Buyer)
)
_ROWS = [(1, b'{"name":"Sam","order_count":1}'), (2, b'{"name":"Ada","order_count":2}')]


class TestSparkStepRunnerDeclaredRead:
    @pytest.mark.parametrize(
        ("declaration", "seed_key", "rows"),
        [(_TABLE, "raw.orders", _ROWS), (_FILE, "orders", _ROWS[1:])],
        ids=["table", "file"],
    )
    def test_steps_receive_shaped_table_and_file_seeds(
        self,
        step_runner: SparkStepRunner,
        declaration: FromTable | FromFile,
        seed_key: str,
        rows: list[tuple[int, bytes]],
    ) -> None:
        class ReadOrders(ETLStep[_ReadParams]):
            orders = declaration
            target = IntoTable("staging.orders").replace()

            def execute(self, params: _ReadParams, *, orders: DataFrame) -> DataFrame:  # type: ignore[override]
                return orders

        result = step_runner.seed(seed_key, rows, ["gate", "buyer"]).run(
            ReadOrders, make(_ReadParams, minimum=2)
        )

        assert result.to_polars().to_dicts() == [{"buyer": {"name": "Ada", "order_count": 2}}]

    @pytest.mark.parametrize(
        "inspect",
        [pytest.param(lambda frame: frame, id="writer"), pytest.param(DataFrame.first, id="step")],
    )
    def test_malformed_json_reports_the_step_and_source_column(
        self,
        step_runner: SparkStepRunner,
        inspect: Callable[[DataFrame], object],
    ) -> None:
        class ReadOrders(ETLStep[_ReadParams]):
            orders = FromTable("raw.orders").parse_json("buyer", Buyer)
            target = IntoTable("staging.orders").replace()

            def execute(self, params: _ReadParams, *, orders: DataFrame) -> DataFrame:  # type: ignore[override]
                inspect(orders)
                return orders

        runner = step_runner.seed("raw.orders", [("oops",)], ["buyer"])
        with pytest.raises(InvalidValue, match=r"ReadOrders.*orders\.buyer"):
            runner.run(ReadOrders, make(_ReadParams, minimum=2))


class TestSparkDeclaredRead:
    def test_first_filter_failure_precedes_rendering_the_next(self, spark: SparkSession) -> None:
        spec = (
            FromTable("raw.orders")
            .where(col("missing") == 1, col("gate") == p.nested.order_count)
            ._to_spec("orders")
        )

        declared = SparkDeclaredRead.of(spec, make(_ReadParams, minimum=2))
        frame = spark.createDataFrame(_ROWS, ["gate", "buyer"])

        with pytest.raises(AnalysisException, match="missing"):
            declared.apply(frame)

    def test_plan_filters_projects_casts_and_decodes_in_order(self, spark: SparkSession) -> None:
        shaped = SparkDeclaredRead.of(
            _TABLE._to_spec("orders"), make(_ReadParams, minimum=2)
        ).apply(spark.createDataFrame(_ROWS, ["gate", "buyer"]))

        plan = shaped._jdf.queryExecution().analyzed().treeString()
        assert re.findall(r"\b(?:Project(?: \[(?:from_json|cast))?|Filter|LogicalRDD)\b", plan) == [
            "Project [from_json",
            "Project [cast",
            "Project",
            "Filter",
            "LogicalRDD",
        ]

    def test_empty_declaration_returns_the_original_frame(self, spark: SparkSession) -> None:
        frame = spark.range(1)

        declared = SparkDeclaredRead.of(
            FromTable("raw.orders")._to_spec("orders"), make(_ReadParams, minimum=0)
        )

        assert declared.apply(frame) is frame

    def test_shaping_submits_no_spark_jobs(self, spark: SparkSession) -> None:
        frame = spark.createDataFrame(_ROWS, ["gate", "buyer"])
        context = spark.sparkContext
        group = "declared-read-shaping"
        previous = context.getLocalProperty("spark.jobGroup.id")
        context.setLocalProperty("spark.jobGroup.id", group)
        try:
            SparkDeclaredRead.of(_TABLE._to_spec("orders"), make(_ReadParams, minimum=2)).apply(
                frame
            )
        finally:
            context.setLocalProperty("spark.jobGroup.id", previous)

        assert context.statusTracker().getJobIdsForGroup(group) == []
