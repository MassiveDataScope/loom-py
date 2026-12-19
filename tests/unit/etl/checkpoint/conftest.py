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
    """A backend, a frame of its engine with the id 1, and how to read the ids back."""

    io: CheckpointIO
    frame: Any
    ids: Callable[[Any], list[int]]


@pytest.fixture
def catalog() -> InMemoryCatalog:
    return InMemoryCatalog(tables={"raw.orders": (), "mart.summary": ()})


@pytest.fixture
def polars_backend() -> StoreBackend:
    return StoreBackend(
        PolarsCheckpointIO({}),
        pl.LazyFrame({"id": [1]}),
        lambda frame: frame.collect()["id"].to_list(),
    )


@pytest.fixture
def spark_backend(spark: SparkSession) -> StoreBackend:
    return StoreBackend(
        SparkCheckpointIO(spark), spark.range(1, 2), lambda frame: [r.id for r in frame.collect()]
    )


@pytest.fixture(params=["polars_backend", pytest.param("spark_backend", marks=pytest.mark.spark)])
def backend(request: pytest.FixtureRequest) -> StoreBackend:
    chosen: StoreBackend = request.getfixturevalue(request.param)
    return chosen
