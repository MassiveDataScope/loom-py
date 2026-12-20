"""The in-memory Spark runner can run with only PySpark installed."""

from __future__ import annotations

import subprocess
import sys
from textwrap import dedent

import pytest

_RUN_WITHOUT_DELTA = """
    import sys
    sys.modules["delta"] = None

    import pytest
    from pyspark.sql import SparkSession
    from loom.core.errors import InvalidValue
    from loom.etl.declarative.source import FromTable
    from loom.etl.declarative.target import IntoTable
    from loom.etl.pipeline import ETLParams, ETLStep, StepSQL
    from loom.etl.testing.spark import SparkStepRunner
    from loom.testing import make

    class Params(ETLParams):
        pass

    class ReadOrders(ETLStep[Params]):
        orders = FromTable("raw.orders")
        target = IntoTable("staging.orders").replace()

        def execute(self, params, *, orders):
            return orders

    class SourceFree(StepSQL[Params, object]):
        target = IntoTable("staging.orders").replace()
        sql = "select 1"

    spark = SparkSession.builder.master("local[1]").getOrCreate()
    runner = SparkStepRunner(spark)
    try:
        exec(sys.argv[1])
    finally:
        spark.stop()
"""


@pytest.mark.spark
class TestSparkRunnerWithoutDelta:
    @pytest.mark.parametrize(
        "check",
        [
            pytest.param(
                'result = runner.seed("raw.orders", [(1,)], ["id"]).run(ReadOrders, make(Params))\n'
                'assert result.to_polars().to_dicts() == [{"id": 1}]',
                id="undeclared-table",
            ),
            pytest.param(
                'with pytest.raises(InvalidValue, match="StepSQL requires at least one source"):\n'
                "    runner.run(SourceFree, make(Params))",
                id="source-free-sql",
            ),
        ],
    )
    def test_in_memory_runner_works_without_delta(self, check: str) -> None:
        pytest.importorskip("pyspark")
        result = subprocess.run(
            [sys.executable, "-c", dedent(_RUN_WITHOUT_DELTA), check],
            capture_output=True,
            text=True,
            timeout=90,
        )

        assert result.returncode == 0, result.stderr
