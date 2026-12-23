"""I/O declaration API for ETL sources, targets, and file formats."""

from __future__ import annotations

from ._errors import UnsupportedFormatError
from ._format import Format
from ._read_options import (
    CsvReadOptions,
    ExcelReadOptions,
    JsonReadOptions,
    ParquetReadOptions,
    ReadOptions,
)
from ._with_agent import WithAgent
from ._write_options import CsvWriteOptions, JsonWriteOptions, ParquetWriteOptions, WriteOptions

__all__ = [
    "Format",
    "ReadOptions",
    "CsvReadOptions",
    "JsonReadOptions",
    "ExcelReadOptions",
    "ParquetReadOptions",
    "WriteOptions",
    "CsvWriteOptions",
    "JsonWriteOptions",
    "ParquetWriteOptions",
    "WithAgent",
    "UnsupportedFormatError",
]
