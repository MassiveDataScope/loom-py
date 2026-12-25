"""Polars source reader of a run."""

from __future__ import annotations

from typing import Any

import polars as pl

from loom.core.errors import InvalidType
from loom.etl.declarative.source import FileSourceSpec, SourceSpec
from loom.etl.engines._store_connectors import StoreConnectors
from loom.etl.ports import SourceReader, StreamingSourceReader

from ._file_reader import PolarsFileReader


class PolarsSourceReader(SourceReader):
    """Read each source with the file reader or with the connector of its store.

    Args:
        connectors: The store connectors of the run.
        files: Reader of the file sources.
    """

    def __init__(self, connectors: StoreConnectors, files: PolarsFileReader) -> None:
        self._connectors = connectors
        self._files = files

    def read(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Read source spec and return lazy frame."""
        if isinstance(spec, FileSourceSpec):
            return self._files.read(spec, params_instance)
        frame: pl.LazyFrame = self._connectors.of(spec).reader().read(spec, params_instance)
        return frame

    def read_streaming(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Read *spec* with a memory-bounded strategy, never falling back to :meth:`read`.

        Args:
            spec: Compiled source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy frame whose ``collect(engine="streaming")`` is memory-bounded.

        Raises:
            InvalidType: When the reader of the store of *spec* cannot stream.
        """
        reader = self._connectors.of(spec).reader()
        if not isinstance(reader, StreamingSourceReader):
            raise InvalidType(
                f"PolarsSourceReader does not support streaming for source kind "
                f"{spec.kind!r}. Streaming is only available for ClickHouse sources."
            )
        frame: pl.LazyFrame = reader.read_streaming(spec, params_instance)
        return frame

    def execute_sql(self, frames: dict[str, Any], query: str) -> pl.LazyFrame:
        """Execute SQL query against backend frames."""
        return execute_sql(frames, query)


def execute_sql(frames: dict[str, pl.LazyFrame], query: str) -> pl.LazyFrame:
    """Execute SQL query against lazy frames registered in a SQLContext."""
    ctx = pl.SQLContext()
    for name, frame in frames.items():
        ctx.register(name, frame)
    return ctx.execute(query, eager=False)


__all__ = [
    "PolarsSourceReader",
    "execute_sql",
]
