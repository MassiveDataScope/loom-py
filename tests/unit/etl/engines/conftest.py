"""Fixtures shared by the engine tests of every backend."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeAlias

import pytest

from tests.unit.etl.engines.doubles import ModelEngine, PolarsEngine, SparkEngine

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

VisitColumns: TypeAlias = Callable[..., dict[str, list[Any]]]


@pytest.fixture
def polars_engine(tmp_path: Path) -> PolarsEngine:
    return PolarsEngine(tmp_path)


@pytest.fixture
def spark_engine(spark: SparkSession, tmp_path: Path) -> SparkEngine:
    return SparkEngine(spark, tmp_path)


@pytest.fixture(params=["polars_engine", pytest.param("spark_engine", marks=pytest.mark.spark)])
def engine(request: pytest.FixtureRequest) -> ModelEngine:
    return request.getfixturevalue(request.param)


@pytest.fixture
def visits() -> VisitColumns:
    """The columns of ``Visit`` rows, each given as ``(visit_id, year, region)``."""

    def columns(*rows: tuple[str, int, str]) -> dict[str, list[Any]]:
        visit_ids, years, regions = (list(column) for column in zip(*rows, strict=True))
        return {
            "visit_id": visit_ids,
            "year": years,
            "region": regions,
            "valid_from": [date(2026, 1, 1)] * len(rows),
            "valid_to": [None] * len(rows),
        }

    return columns
