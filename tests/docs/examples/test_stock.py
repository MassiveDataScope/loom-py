"""Tests of the stock step on local Delta tables."""

from datetime import date
from pathlib import Path

import pytest

from loom.etl.testing import PolarsStepRunner
from tests.docs.examples.stock import DailyParams, UpdateStock

TODAY = date(2026, 3, 30)
YESTERDAY = date(2026, 3, 29)
STOCK = ("product_id", "counted_at", "units")


@pytest.fixture
def runner(tmp_path: Path) -> PolarsStepRunner:
    """``delta_root`` makes the runner write real tables, so a merge can be asserted."""
    return (
        PolarsStepRunner(delta_root=tmp_path)
        .seed(
            "raw.stock_counts",
            [(1, TODAY, 8, 10), (1, TODAY, 17, 7), (2, TODAY, 9, 4), (3, YESTERDAY, 9, 99)],
            ("product_id", "count_date", "counted_at", "units"),
        )
        .seed("mart.stock", [(1, 12, 20), (3, 12, 5)], STOCK)
    )


class TestUpdateStock:
    def test_merges_the_last_count_of_the_day(self, runner: PolarsStepRunner) -> None:
        result = runner.run(UpdateStock, DailyParams(run_date=TODAY))

        assert (result.merged.inserted, result.merged.updated) == (1, 1)
        stock = runner.table("mart.stock").to_polars().select(STOCK).sort("product_id")
        assert stock.rows() == [(1, 17, 7), (2, 9, 4), (3, 12, 5)]

    def test_a_second_run_changes_nothing(self, runner: PolarsStepRunner) -> None:
        runner.run(UpdateStock, DailyParams(run_date=TODAY))
        first = runner.table("mart.stock").to_polars().sort("product_id")

        runner.run(UpdateStock, DailyParams(run_date=TODAY))

        assert runner.table("mart.stock").to_polars().sort("product_id").equals(first)
