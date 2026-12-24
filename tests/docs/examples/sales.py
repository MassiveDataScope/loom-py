"""Snapshot the shops of MongoDB and build the daily and monthly sales."""

from datetime import date

import polars as pl

from loom.etl.declarative.expr import col, params
from loom.etl.declarative.source import FromMongo, FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep


class SalesParams(ETLParams):
    """The parameters of a run."""

    run_date: date


class ShopDocument:
    """The fields read from each document of the ``shops`` collection."""

    shop_id: str
    city: str


class SnapshotShops(ETLStep[SalesParams]):
    """Store the whole collection in the partition of the run day."""

    shops = FromMongo("shops").with_schema(ShopDocument)
    target = IntoTable("staging.shops").replace_partitions(
        values={"snapshot_date": params.run_date}
    )

    def execute(self, params: SalesParams, *, shops: pl.LazyFrame) -> pl.LazyFrame:
        return shops.with_columns(snapshot_date=pl.lit(params.run_date))


class BuildDailySales(ETLStep[SalesParams]):
    """Replace the days that arrived in this run; a day that did not arrive stays.

    Each load of ``raw.tickets`` brings complete days, all of the month of the run.
    """

    tickets = (
        FromTable("raw.tickets")
        .where(col("loaded_on") == params.run_date)
        .columns("shop_id", "sold_on", "amount")
    )
    shops = (
        FromTable("staging.shops")
        .where(col("snapshot_date") == params.run_date)
        .columns("shop_id", "city")
    )
    target = IntoTable("mart.daily_sales").replace_by("sold_on")

    def execute(
        self, params: SalesParams, *, tickets: pl.LazyFrame, shops: pl.LazyFrame
    ) -> pl.LazyFrame:
        return (
            tickets.join(shops, on="shop_id", how="left")
            .group_by("sold_on", "city")
            .agg(pl.col("amount").sum())
        )


class BuildMonthlySales(ETLStep[SalesParams]):
    """Replace the partition of the month of the run, even when it has no sales."""

    daily = FromTable("mart.daily_sales").columns("sold_on", "city", "amount")
    target = IntoTable("mart.monthly_sales").replace_partitions(
        values={"year": params.run_date.year, "month": params.run_date.month}
    )

    def execute(self, params: SalesParams, *, daily: pl.LazyFrame) -> pl.LazyFrame:
        month = params.run_date.replace(day=1)
        return (
            daily.filter(pl.col("sold_on").dt.truncate("1mo") == month)
            .group_by("city")
            .agg(pl.col("amount").sum())
            .with_columns(
                year=pl.lit(month.year, dtype=pl.Int64), month=pl.lit(month.month, dtype=pl.Int64)
            )
        )


class SalesProcess(ETLProcess[SalesParams]):
    """Steps run in order."""

    steps = [SnapshotShops, BuildDailySales, BuildMonthlySales]


class SalesPipeline(ETLPipeline[SalesParams]):
    """What ``ETLRunner`` runs."""

    processes = [SalesProcess]
