"""The engines a checkpoint store is tested over."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import polars as pl
import pytest

from loom.etl.checkpoint import CheckpointIO
from loom.etl.engines.polars._checkpoint import PolarsCheckpointIO
from loom.etl.engines.spark._checkpoint import SparkCheckpointIO
from loom.etl.testing import InMemoryCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class StoreBackend:
    """How to open the I/O of an engine, build one of its frames and read the rows back."""

    open_io: Callable[[], CheckpointIO]
    frame: Callable[[list[dict[str, Any]]], Any]
    rows: Callable[[Any], list[dict[str, Any]]]


@pytest.fixture
def catalog() -> InMemoryCatalog:
    return InMemoryCatalog(tables={"raw.orders": (), "mart.summary": ()})


@pytest.fixture
def polars_backend() -> StoreBackend:
    return StoreBackend(
        lambda: PolarsCheckpointIO({}),
        pl.LazyFrame,
        lambda frame: frame.collect().to_dicts(),
    )


@pytest.fixture
def spark_backend(spark: SparkSession) -> StoreBackend:
    return StoreBackend(
        lambda: SparkCheckpointIO(spark),
        spark.createDataFrame,
        lambda frame: [row.asDict() for row in frame.collect()],
    )


@pytest.fixture(params=["polars_backend", pytest.param("spark_backend", marks=pytest.mark.spark)])
def backend(request: pytest.FixtureRequest) -> StoreBackend:
    chosen: StoreBackend = request.getfixturevalue(request.param)
    return chosen
