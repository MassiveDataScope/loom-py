"""The engines a temp store is tested over."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from loom.etl.engines.polars._temp import PolarsTempIO
from loom.etl.engines.spark._temp import SparkTempIO
from loom.etl.testing import InMemoryCatalog
from tests.unit.etl.temp.doubles import SalesRuns, StoreBackend

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@pytest.fixture
def catalog() -> InMemoryCatalog:
    return InMemoryCatalog(tables={"raw.orders": (), "mart.summary": ()})


@pytest.fixture
def polars_backend() -> StoreBackend:
    return StoreBackend(
        lambda: PolarsTempIO({}),
        pl.LazyFrame,
        lambda frame: frame.collect().to_dicts(),
    )


@pytest.fixture
def spark_backend(spark: SparkSession) -> StoreBackend:
    return StoreBackend(
        lambda: SparkTempIO(spark),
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
