"""Load the stock counts of a day into the current stock."""

from datetime import date

import polars as pl

from loom.etl.declarative.expr import col, params
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep


class DailyParams(ETLParams):
    """The parameters of a run."""

    run_date: date


class UpdateStock(ETLStep[DailyParams]):
    """Keep the last count of each product; running a day twice changes nothing."""

    counts = (
        FromTable("raw.stock_counts")
        .where(col("count_date") == params.run_date)
        .columns("product_id", "counted_at", "units")
    )
    target = IntoTable("mart.stock").upsert(keys=("product_id",))

    def execute(self, params: DailyParams, *, counts: pl.LazyFrame) -> pl.LazyFrame:
        return counts.sort("counted_at").unique("product_id", keep="last", maintain_order=True)


class StockProcess(ETLProcess[DailyParams]):
    """Steps run in order."""

    steps = [UpdateStock]


class StockPipeline(ETLPipeline[DailyParams]):
    """What ``ETLRunner`` runs."""

    processes = [StockProcess]
