"""Polars source reader."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from loom.core.errors import InvalidType, InvalidUse

if TYPE_CHECKING:
    from loom.etl.io.sources._clickhouse import ClickHouseSourceReader
    from loom.etl.io.sources._dynamodb import DynamoDBSourceReader
    from loom.etl.io.sources._mongo import MongoSourceReader

import polars as pl

from loom.etl.declarative._format import Format
from loom.etl.declarative._read_options import CsvReadOptions, ExcelReadOptions, JsonReadOptions
from loom.etl.declarative.source import FileSourceSpec, SourceSpec, TableSourceSpec
from loom.etl.declarative.source._specs import (
    ClickHouseSourceSpec,
    DynamoDBSourceSpec,
    JsonColumnSpec,
    MongoSourceSpec,
)
from loom.etl.engines._format_registry import resolve_format_handler
from loom.etl.engines._path_template import resolve_file_uri
from loom.etl.ports.contracts import SourceReader
from loom.etl.storage._file_locator import FileLocator
from loom.etl.storage._locator import StorageLocator

from ._declared_read import PolarsDeclaredRead
from ._frame import FrameT

_log = logging.getLogger(__name__)


def decode_json_columns(frame: FrameT, json_columns: Iterable[JsonColumnSpec]) -> FrameT:
    """Decode JSON string columns the way :class:`PolarsSourceReader` does at read time.

    Each column named in *json_columns* holds JSON text and is replaced by the
    value decoded into its declared :class:`~loom.etl.schema.FrameType`. A null or
    JSON ``null`` value decodes to null.

    With :attr:`~loom.etl.schema.JsonMismatch.FAIL` a value that does
    not fit its declared type raises :class:`~loom.etl.schema.JsonRefusal` when the
    frame is consumed. With ``NULL`` it becomes null and its siblings are kept.
    Other columns pass through unchanged.

    Use it to reproduce in a test what a step receives from a source declared
    with ``parse_json``.

    Args:
        frame: Eager or lazy frame holding the JSON text columns.
        json_columns: Column declarations, e.g. ``FromTable(...).json_columns``
            or ``FromFile(...).json_columns``.

    Returns:
        A frame of the same kind as *frame*, or *frame* itself when
        *json_columns* is empty.

    Example::

        from loom.etl.engines.polars import decode_json_columns

        events = FromTable("raw.events").parse_json("payload", Payload)
        decoded = decode_json_columns(raw_frame, events.json_columns)
    """
    return PolarsDeclaredRead(json_columns=tuple(json_columns)).apply(frame)


class PolarsSourceReader(SourceReader):
    """Read table, file, and MongoDB sources using Polars."""

    def __init__(
        self,
        locator: StorageLocator,
        *,
        file_locator: FileLocator | None = None,
        mongo_reader: MongoSourceReader | None = None,
        clickhouse_reader: ClickHouseSourceReader | None = None,
        dynamodb_reader: DynamoDBSourceReader | None = None,
    ) -> None:
        self._locator = locator
        self._file_locator = file_locator
        self._mongo_reader: MongoSourceReader | None = mongo_reader
        self._clickhouse_reader: ClickHouseSourceReader | None = clickhouse_reader
        self._dynamodb_reader: DynamoDBSourceReader | None = dynamodb_reader

    def read(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Read source spec and return lazy frame."""
        if isinstance(spec, TableSourceSpec):
            return self._read_table(spec, params_instance)
        if isinstance(spec, FileSourceSpec):
            return self._read_file(spec, params_instance)
        if isinstance(spec, MongoSourceSpec):
            return self._read_mongo(spec, params_instance)
        if isinstance(spec, ClickHouseSourceSpec):
            return self._read_clickhouse(spec, params_instance)
        if isinstance(spec, DynamoDBSourceSpec):
            return self._read_dynamodb(spec, params_instance)
        raise InvalidType(
            f"PolarsSourceReader does not support source kind {spec.kind!r}. "
            "TEMP sources are handled by CheckpointStore."
        )

    def read_streaming(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Route streaming reads to the matching capability-aware sub-reader.

        Only ``ClickHouseSourceSpec`` is supported today; other kinds raise
        :class:`TypeError`. We refuse to silently fall back to ``read()``
        because a step that opts into streaming for memory safety must fail
        loudly rather than risk OOM on a non-streaming path.

        Args:
            spec: Compiled source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy frame whose ``collect(engine="streaming")`` is memory-bounded.

        Raises:
            InvalidType: When *spec* is not a ClickHouse spec, or the matching
                sub-reader was not configured at construction time.
        """
        if isinstance(spec, ClickHouseSourceSpec):
            return self._read_clickhouse_streaming(spec, params_instance)
        raise InvalidType(
            f"PolarsSourceReader does not support streaming for source kind "
            f"{spec.kind!r}. Streaming is only available for ClickHouse sources."
        )

    def _read_mongo(self, spec: MongoSourceSpec, params_instance: Any) -> pl.LazyFrame:
        if self._mongo_reader is None:
            raise InvalidUse(
                "MongoSourceSpec requires a MongoSourceReader injected at construction time. "
                "Set mongo_reader= when constructing PolarsSourceReader."
            )
        frame: pl.LazyFrame = self._mongo_reader.read(spec, params_instance)
        return frame

    def _read_dynamodb(self, spec: DynamoDBSourceSpec, params_instance: Any) -> pl.LazyFrame:
        if self._dynamodb_reader is None:
            raise InvalidUse(
                "DynamoDBSourceSpec requires a DynamoDBSourceReader injected at "
                "construction time. "
                "Set dynamodb_reader= when constructing PolarsSourceReader."
            )
        frame: pl.LazyFrame = self._dynamodb_reader.read(spec, params_instance)
        return frame

    def _read_clickhouse(
        self,
        spec: ClickHouseSourceSpec,
        params_instance: Any,
    ) -> pl.LazyFrame:
        if self._clickhouse_reader is None:
            raise InvalidUse(
                "ClickHouseSourceSpec requires a ClickHouseSourceReader "
                "injected at construction time. "
                "Set clickhouse_reader= when constructing PolarsSourceReader."
            )
        frame: pl.LazyFrame = self._clickhouse_reader.read(spec, params_instance)
        return frame

    def _read_clickhouse_streaming(
        self,
        spec: ClickHouseSourceSpec,
        params_instance: Any,
    ) -> pl.LazyFrame:
        if self._clickhouse_reader is None:
            raise InvalidUse(
                "ClickHouseSourceSpec requires a ClickHouseSourceReader "
                "injected at construction time. "
                "Set clickhouse_reader= when constructing PolarsSourceReader."
            )
        frame: pl.LazyFrame = self._clickhouse_reader.read_streaming(spec, params_instance)
        return frame

    def execute_sql(self, frames: dict[str, Any], query: str) -> pl.LazyFrame:
        """Execute SQL query against backend frames."""
        return execute_sql(frames, query)

    def _read_table(self, spec: TableSourceSpec, params: Any) -> pl.LazyFrame:
        """Read Delta table."""
        ref = spec.table_ref
        location = self._locator.locate_path(ref)
        frame = pl.scan_delta(location.uri, storage_options=location.driver_storage_options())
        return PolarsDeclaredRead.of(spec, params).apply(frame)

    def _read_file(self, spec: FileSourceSpec, params_instance: Any) -> pl.LazyFrame:
        """Read file (CSV, JSON, XLSX, Parquet), resolving alias if needed."""
        path = self._resolve_file_path(spec, params_instance)
        frame = self._read_file_by_format(path, spec.format, spec.read_options)
        return PolarsDeclaredRead.of(spec, params_instance).apply(frame)

    def _resolve_file_path(self, spec: FileSourceSpec, params_instance: Any) -> str:
        """Return the physical URI for *spec*, resolving alias and template."""
        return resolve_file_uri(
            spec.path,
            is_alias=spec.is_alias,
            locator=self._file_locator,
            params_instance=params_instance,
            role="FromFile.from_alias",
        )

    @staticmethod
    def _read_file_by_format(path: str, format: Any, options: Any) -> pl.LazyFrame:
        """Dispatch to format-specific reader."""
        readers: dict[Format, Callable[[str, Any], pl.LazyFrame]] = {
            Format.CSV: PolarsSourceReader._read_csv,
            Format.JSON: PolarsSourceReader._read_json,
            Format.XLSX: PolarsSourceReader._read_xlsx,
            Format.PARQUET: PolarsSourceReader._read_parquet,
        }
        reader = resolve_format_handler(format, readers)
        return reader(path, options)

    @staticmethod
    def _read_csv(path: str, options: Any) -> pl.LazyFrame:
        csv_opts = options if isinstance(options, CsvReadOptions) else CsvReadOptions()
        kwargs: dict[str, Any] = {
            "separator": csv_opts.separator,
            "has_header": csv_opts.has_header,
            "encoding": csv_opts.encoding,
            "infer_schema_length": csv_opts.infer_schema_length,
            "skip_rows": csv_opts.skip_rows,
        }
        if csv_opts.null_values:
            kwargs["null_values"] = list(csv_opts.null_values)
        return pl.scan_csv(path, **kwargs)

    @staticmethod
    def _read_json(path: str, options: Any) -> pl.LazyFrame:
        json_opts = options if isinstance(options, JsonReadOptions) else JsonReadOptions()
        return pl.scan_ndjson(path, infer_schema_length=json_opts.infer_schema_length)

    @staticmethod
    def _read_xlsx(path: str, options: Any) -> pl.LazyFrame:
        excel_opts = options if isinstance(options, ExcelReadOptions) else ExcelReadOptions()
        if excel_opts.sheet_name is not None:
            df = pl.read_excel(
                path,
                sheet_name=excel_opts.sheet_name,
                has_header=excel_opts.has_header,
            )
        else:
            df = pl.read_excel(path, has_header=excel_opts.has_header)
        return df.lazy()

    @staticmethod
    def _read_parquet(path: str, _options: Any) -> pl.LazyFrame:
        return pl.scan_parquet(path)


def execute_sql(frames: dict[str, pl.LazyFrame], query: str) -> pl.LazyFrame:
    """Execute SQL query against lazy frames registered in a SQLContext."""
    ctx = pl.SQLContext()
    for name, frame in frames.items():
        ctx.register(name, frame)
    return ctx.execute(query, eager=False)


__all__ = [
    "PolarsSourceReader",
    "decode_json_columns",
    "execute_sql",
]
