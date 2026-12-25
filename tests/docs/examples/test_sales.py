"""Tests of the sales steps."""

from datetime import date
from pathlib import Path

import pytest

from loom.etl.testing import PolarsStepRunner
from tests.docs.examples.sales import (
    BuildDailySales,
    BuildMonthlySales,
    SalesParams,
    SnapshotShops,
)

FEBRUARY = date(2026, 2, 27)
MARCH_1 = date(2026, 3, 1)
MARCH_2 = date(2026, 3, 2)
RUN = SalesParams(run_date=MARCH_2)
DAILY = ("sold_on", "city", "amount")
MONTHLY = ("year", "month", "city", "amount")


@pytest.fixture
def runner(tmp_path: Path) -> PolarsStepRunner:
    """Writes real Delta tables, so what a replace keeps can be asserted."""
    return PolarsStepRunner(delta_root=tmp_path)


class TestSnapshotShops:
    def test_replaces_the_partition_of_the_run_day(self) -> None:
        """A MongoDB source is seeded by its attribute name, without ``delta_root``."""
        runner = PolarsStepRunner().seed("shops", [("s1", "Madrid")], ("shop_id", "city"))

        result = runner.run(SnapshotShops, RUN)

        assert result.to_polars()["snapshot_date"].to_list() == [MARCH_2]
        assert runner.resolved_predicate == "(\"snapshot_date\" = '2026-03-02')"


class TestBuildDailySales:
    def test_replaces_the_days_that_arrived_and_keeps_the_others(
        self, runner: PolarsStepRunner
    ) -> None:
        runner.seed(
            "raw.tickets",
            [
                ("s1", MARCH_1, 10.0, MARCH_2),
                ("s1", MARCH_1, 5.0, MARCH_2),
                ("s1", MARCH_1, 99.0, MARCH_1),
            ],
            ("shop_id", "sold_on", "amount", "loaded_on"),
        )
        runner.seed(
            "staging.shops",
            [("s1", "Vigo", MARCH_1), ("s1", "Madrid", MARCH_2)],
            ("shop_id", "city", "snapshot_date"),
        )
        runner.seed(
            "mart.daily_sales",
            [(FEBRUARY, "Madrid", 7.0), (MARCH_1, "Madrid", 1.0), (MARCH_1, "Lugo", 3.0)],
            DAILY,
        )

        runner.run(BuildDailySales, RUN)

        sales = runner.table("mart.daily_sales").to_polars().select(DAILY).sort("sold_on")
        assert sales.rows() == [(FEBRUARY, "Madrid", 7.0), (MARCH_1, "Madrid", 15.0)]


class TestBuildMonthlySales:
    def test_empties_a_month_left_without_sales_and_keeps_the_others(
        self, runner: PolarsStepRunner
    ) -> None:
        """The first runs create the table partitioned; a seeded table would not be."""
        february = (FEBRUARY, "Madrid", 7.0)
        runner.seed("mart.daily_sales", [february, (MARCH_1, "Madrid", 1.0)], DAILY)
        runner.run(BuildMonthlySales, SalesParams(run_date=FEBRUARY))
        runner.run(BuildMonthlySales, RUN)
        before = runner.table("mart.monthly_sales").to_polars().select(MONTHLY).sort("month")
        runner.seed("mart.daily_sales", [february], DAILY)

        runner.run(BuildMonthlySales, RUN)

        sales = runner.table("mart.monthly_sales").to_polars().select(MONTHLY)
        assert before.rows() == [(2026, 2, "Madrid", 7.0), (2026, 3, "Madrid", 1.0)]
        assert sales.rows() == [(2026, 2, "Madrid", 7.0)]
