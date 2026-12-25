"""Polars reader of files."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import polars as pl

from loom.etl.declarative._format import Format
from loom.etl.declarative._read_options import CsvReadOptions, ExcelReadOptions, JsonReadOptions
from loom.etl.declarative.source import FileSourceSpec
from loom.etl.engines._format_registry import resolve_format_handler
from loom.etl.storage._file_locator import FileLocator, FileRoutes

from ._declared_read import PolarsDeclaredRead


class PolarsFileReader:
    """Read file sources (CSV, JSON, XLSX, Parquet) by their format.

    Args:
        locator: Where each file alias points; ``None`` when no route is configured.
    """

    def __init__(self, locator: FileLocator | None = None) -> None:
        self._files = FileRoutes(locator)

    def read(self, spec: FileSourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Read the file of *spec*, resolving its alias if needed.

        Args:
            spec: Compiled file source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy frame of the file.
        """
        path = self._files.uri(spec, params_instance)
        frame = self._read_file_by_format(path, spec.format, spec.read_options)
        return PolarsDeclaredRead.of(spec, params_instance).apply(frame)

    @staticmethod
    def _read_file_by_format(path: str, format: Any, options: Any) -> pl.LazyFrame:
        """Dispatch to format-specific reader."""
        readers: dict[Format, Callable[[str, Any], pl.LazyFrame]] = {
            Format.CSV: PolarsFileReader._read_csv,
            Format.JSON: PolarsFileReader._read_json,
            Format.XLSX: PolarsFileReader._read_xlsx,
            Format.PARQUET: PolarsFileReader._read_parquet,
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


__all__ = ["PolarsFileReader"]
