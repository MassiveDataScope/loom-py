"""Unit tests of the Spark checkpoint backend over a session double."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.etl.engines.spark._checkpoint import SparkCheckpointIO


class AnalysisException(Exception):
    """Stands for the pyspark error of a missing path."""

    __module__ = "pyspark.sql.utils"


class FailingSession:
    """A Spark session whose Parquet reads raise *error*."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    @property
    def read(self) -> FailingSession:
        return self

    def parquet(self, _path: str) -> Any:
        raise self._error


class TestSparkCheckpointIO:
    def test_probe_finds_nothing_at_a_missing_path(self) -> None:
        backend = SparkCheckpointIO(FailingSession(AnalysisException("missing")))

        assert backend.probe("orders", "/var/lib/loom/missing") is None

    def test_probe_raises_any_other_read_error(self) -> None:
        backend = SparkCheckpointIO(FailingSession(RuntimeError("boom")))

        with pytest.raises(RuntimeError, match="boom"):
            backend.probe("orders", "/var/lib/loom/missing")

    def test_write_refuses_a_frame_that_is_not_from_spark(self) -> None:
        backend = SparkCheckpointIO(FailingSession(RuntimeError("unused")))

        with pytest.raises(InvalidType, match="Spark backend expects pyspark"):
            backend.write("orders", "/var/lib/loom/tmp", object(), append=False)
