"""Regression tests for the declared read applied to Spark runner seeds."""

from __future__ import annotations

import pytest
from pyspark.sql import DataFrame

from loom.etl import ETLParams, ETLStep, Format, FromFile, FromTable, IntoTable, col
from loom.etl.declarative.expr._params import params as p
from loom.etl.schema import ColumnSchema, LoomDtype
from loom.etl.testing.spark import SparkStepRunner
from loom.testing import make
from tests.unit.etl.models import Buyer


class _ReadParams(ETLParams):
    minimum: int


class TestSparkStepRunnerDeclaredRead:
    @pytest.mark.parametrize(
        ("declaration", "seed_key", "rows", "columns", "expected"),
        [
            pytest.param(
                FromTable("raw.orders"), "raw.orders", [(1,)], ["id"], [{"id": 1}], id="undeclared"
            ),
            pytest.param(
                FromTable("raw.orders").where(col("id") >= p.minimum),
                "raw.orders",
                [(1,), (2,)],
                ["id"],
                [{"id": 2}],
                id="where",
            ),
            pytest.param(
                FromFile("orders.parquet", format=Format.PARQUET).columns("id"),
                "orders",
                [(1, "drop")],
                ["id", "note"],
                [{"id": 1}],
                id="columns",
            ),
            pytest.param(
                FromFile("orders.parquet", format=Format.PARQUET).with_schema(
                    (make(ColumnSchema, name="id", dtype=LoomDtype.INT64),)
                ),
                "orders",
                [("2",)],
                ["id"],
                [{"id": 2}],
                id="schema",
            ),
            pytest.param(
                FromTable("raw.orders").parse_json("buyer", Buyer),
                "raw.orders",
                [('{"name":"Ada","order_count":2}',)],
                ["buyer"],
                [{"buyer": {"name": "Ada", "order_count": 2}}],
                id="parse_json",
            ),
        ],
    )
    def test_seeded_read(
        self,
        step_runner: SparkStepRunner,
        declaration: FromTable | FromFile,
        seed_key: str,
        rows: list[tuple[object, ...]],
        columns: list[str],
        expected: list[dict[str, object]],
    ) -> None:
        class ReadOrders(ETLStep[_ReadParams]):
            orders = declaration
            target = IntoTable("staging.orders").replace()

            def execute(self, params: _ReadParams, *, orders: DataFrame) -> DataFrame:  # type: ignore[override]
                return orders

        result = step_runner.seed(seed_key, rows, columns).run(
            ReadOrders, make(_ReadParams, minimum=2)
        )

        assert result.to_polars().to_dicts() == expected
