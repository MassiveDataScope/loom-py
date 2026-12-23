"""SparkTargetWriter pins the rows of a frame without localCheckpoint() by persisting it.

A Spark Connect DataFrame of pyspark 3.5 raises ``NOT_IMPLEMENTED`` on
``localCheckpoint()``; the fake below stands for it, and a fake delta-spark
``DeltaTable`` stands for the existing table, so no JVM is needed.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import types as T
from pyspark.storagelevel import StorageLevel

from loom.etl.declarative.target import EmptyReplaceError, IntoTable
from loom.etl.engines.spark._writer import SparkTargetWriter
from tests.unit.etl.doubles import lake


class _ConnectLikeFrame:
    """Records the calls the writer makes on a frame that cannot be checkpointed.

    Args:
        rows:       The rows a count finds.
        save_error: What saving the frame raises; ``None`` saves it.
    """

    isStreaming = False
    schema = T.StructType([])

    def __init__(self, rows: int, save_error: Exception | None = None) -> None:
        self._rows = rows
        self._save_error = save_error
        self.calls: list[tuple[str, Any]] = []

    @property
    def write(self) -> _ConnectLikeFrame:
        return self

    def format(self, _source: str) -> _ConnectLikeFrame:
        return self

    def option(self, _key: str, _value: str) -> _ConnectLikeFrame:
        return self

    def mode(self, _mode: str) -> _ConnectLikeFrame:
        return self

    def select(self, _columns: list[str]) -> _ConnectLikeFrame:
        return self

    def save(self, _path: str) -> None:
        if self._save_error is not None:
            raise self._save_error
        self.calls.append(("save", None))

    def localCheckpoint(self, eager: bool = True) -> Any:
        raise AssertionError("localCheckpoint() must not be called on this frame")

    def persist(self, storageLevel: StorageLevel) -> _ConnectLikeFrame:
        self.calls.append(("persist", storageLevel))
        return self

    def count(self) -> int:
        self.calls.append(("count", None))
        return self._rows

    def unpersist(self, blocking: bool = False) -> _ConnectLikeFrame:
        self.calls.append(("unpersist", blocking))
        return self


class _StoredDeltaTable:
    """A delta-spark ``DeltaTable`` with no columns, which every path opens."""

    @classmethod
    def forPath(cls, _spark: Any, _path: str) -> _StoredDeltaTable:
        return cls()

    def toDF(self) -> _ConnectLikeFrame:
        return _ConnectLikeFrame(rows=0)


@pytest.fixture
def writer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SparkTargetWriter:
    """A writer whose target table exists and has no columns."""
    monkeypatch.setattr("loom.etl.engines.spark._schema.DeltaTable", _StoredDeltaTable)
    return SparkTargetWriter(object(), lake(tmp_path))  # type: ignore[arg-type]


def _spec() -> Any:
    return IntoTable("silver.dim_dealer").replace(allow_empty=False)._to_spec()


class TestPinRowsWithoutLocalCheckpoint:
    def test_the_frame_is_persisted_counted_written_and_released(
        self, writer: SparkTargetWriter
    ) -> None:
        frame = _ConnectLikeFrame(rows=2)

        writer.write(frame, _spec(), None)  # type: ignore[arg-type]

        assert frame.calls == [
            ("persist", StorageLevel.MEMORY_AND_DISK),
            ("count", None),
            ("save", None),
            ("unpersist", False),
        ]

    def test_an_empty_frame_is_released_before_the_error(self, writer: SparkTargetWriter) -> None:
        frame = _ConnectLikeFrame(rows=0)
        spec = _spec()

        with pytest.raises(EmptyReplaceError, match="silver.dim_dealer"):
            writer.write(frame, spec, None)  # type: ignore[arg-type]

        assert [name for name, _ in frame.calls] == ["persist", "count", "unpersist"]

    def test_the_frame_is_released_when_the_write_fails(self, writer: SparkTargetWriter) -> None:
        frame = _ConnectLikeFrame(rows=1, save_error=RuntimeError("write failed"))
        spec = _spec()

        with pytest.raises(RuntimeError, match="write failed"):
            writer.write(frame, spec, None)  # type: ignore[arg-type]

        assert [name for name, _ in frame.calls] == ["persist", "count", "unpersist"]
