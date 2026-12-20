"""Unit tests of the Spark checkpoint backend over a session double."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.etl.engines.spark._checkpoint import SparkCheckpointIO
from tests.unit.etl.checkpoint.doubles import StoreBackend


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


class RecordedFrame:
    """A DataFrame double that records the mode and path it is written with."""

    schema = None

    def __init__(self) -> None:
        self.written: list[tuple[str, str]] = []

    @property
    def write(self) -> RecordedFrame:
        return self

    def mode(self, mode: str) -> RecordedFrame:
        self._mode = mode
        return self

    def parquet(self, path: str) -> None:
        self.written.append((self._mode, path))


class TestSparkCheckpointIO:
    @pytest.mark.parametrize(
        "module",
        ["pyspark.sql.dataframe", "pyspark.sql.connect.dataframe"],
        ids=["classic", "connect"],
    )
    @pytest.mark.parametrize(
        ("writer", "folder"),
        [(None, "orders"), ("WebStep", "orders/WebStep")],
        ids=["whole", "part"],
    )
    def test_write_stores_a_spark_frame_under_its_name(
        self, module: str, writer: str | None, folder: str
    ) -> None:
        frame = type("DataFrame", (RecordedFrame,), {"__module__": module})()
        backend = SparkCheckpointIO(FailingSession(RuntimeError("unused")))

        backend.write("orders", "/var/lib/loom/tmp", frame, writer=writer)

        assert frame.written == [("overwrite", f"/var/lib/loom/tmp/{folder}")]

    def test_probe_finds_nothing_at_a_missing_path(self) -> None:
        backend = SparkCheckpointIO(FailingSession(AnalysisException("missing")))

        assert backend.probe("orders", "/var/lib/loom/missing", writer=None) is None

    def test_probe_raises_any_other_read_error(self) -> None:
        backend = SparkCheckpointIO(FailingSession(RuntimeError("boom")))

        with pytest.raises(RuntimeError, match="boom"):
            backend.probe("orders", "/var/lib/loom/missing", writer=None)

    def test_write_refuses_a_frame_that_is_not_from_spark(self) -> None:
        backend = SparkCheckpointIO(FailingSession(RuntimeError("unused")))

        with pytest.raises(InvalidType, match="Spark backend expects pyspark"):
            backend.write("orders", "/var/lib/loom/tmp", object(), writer=None)

    @pytest.mark.spark
    @pytest.mark.parametrize(
        ("one", "other", "value"),
        [("ID", "id", 2), ("I", "ı", 2), ("ID", "id", [2])],
        ids=["case", "letter", "case-and-type"],
    )
    def test_union_refuses_two_columns_that_spark_reads_as_one(
        self, spark_backend: StoreBackend, one: str, other: str, value: Any
    ) -> None:
        parts = [spark_backend.frame([{one: 1}]), spark_backend.frame([{other: value}])]

        with pytest.raises(InvalidType, match=f"'sales'.*'{one}'.*'{other}'"):
            spark_backend.open_io().union("sales", parts)

    @pytest.mark.spark
    def test_union_keeps_two_columns_that_spark_tells_apart(
        self, spark_backend: StoreBackend
    ) -> None:
        parts = [spark_backend.frame([{"ß": 1}]), spark_backend.frame([{"ss": 2}])]

        rows = spark_backend.rows(spark_backend.open_io().union("sales", parts))

        assert rows == [{"ß": 1, "ss": None}, {"ß": None, "ss": 2}]
