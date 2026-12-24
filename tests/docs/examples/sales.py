"""Snapshot the orders of MongoDB every day and build the sales tables from them."""

from datetime import date

import polars as pl

from loom.etl.declarative.expr import col, params
from loom.etl.declarative.source import FromMongo, FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep


class SalesParams(ETLParams):
    """The parameters of a run."""

    run_date: date


class OrderDocument:
    """The fields read from each document of the ``orders`` collection."""

    order_id: str
    shop_id: str
    sold_on: date
    amount: float


class SnapshotOrders(ETLStep[SalesParams]):
    """Store the whole collection in the partition of the run day."""

    orders = FromMongo("orders").with_schema(OrderDocument)
    target = IntoTable("staging.orders").replace_partitions("snapshot_date")

    def execute(self, params: SalesParams, *, orders: pl.LazyFrame) -> pl.LazyFrame:
        return orders.with_columns(snapshot_date=pl.lit(params.run_date))


class BuildDailySales(ETLStep[SalesParams]):
    """Replace the days the snapshot has; the table is not partitioned by day."""

    orders = (
        FromTable("staging.orders")
        .where(col("snapshot_date") == params.run_date)
        .columns("shop_id", "sold_on", "amount")
    )
    shops = FromTable("raw.shops").columns("shop_id", "city")
    target = IntoTable("mart.daily_sales").replace_by("sold_on")

    def execute(
        self, params: SalesParams, *, orders: pl.LazyFrame, shops: pl.LazyFrame
    ) -> pl.LazyFrame:
        return (
            orders.join(shops, on="shop_id", how="left")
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
    """Each step reads what the one before wrote."""

    steps = [SnapshotOrders, BuildDailySales, BuildMonthlySales]


class SalesPipeline(ETLPipeline[SalesParams]):
    """What ``ETLRunner`` runs."""

    processes = [SalesProcess]
