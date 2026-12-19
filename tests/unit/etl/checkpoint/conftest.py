"""The engines a checkpoint store is tested over."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from loom.etl.engines.polars._checkpoint import PolarsCheckpointIO
from loom.etl.engines.spark._checkpoint import SparkCheckpointIO
from loom.etl.testing import InMemoryCatalog
from tests.unit.etl.checkpoint.doubles import SalesRuns, StoreBackend

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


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


@pytest.fixture
def runs(tmp_path: Path, backend: StoreBackend) -> SalesRuns:
    return SalesRuns(tmp_path, backend)
