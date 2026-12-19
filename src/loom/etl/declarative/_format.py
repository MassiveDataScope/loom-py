"""File formats of ETL sources and targets, and the error for one a backend lacks."""

from __future__ import annotations

from collections.abc import Iterable
from enum import StrEnum

from loom.core.errors import DomainError, InvalidValue
from loom.core.errors.codes import ErrorCode


class Format(StrEnum):
    """Supported I/O formats for ETL sources and targets.

    Used by :class:`~loom.etl.FromFile` and :class:`~loom.etl.IntoFile` to
    declare the physical format of a file-based source or target.
    :attr:`DELTA` is the implicit format for :class:`~loom.etl.FromTable` and
    :class:`~loom.etl.IntoTable` — it does not need to be set explicitly there.

    Example::

        target = IntoFile("s3://exports/report_{run_date}.csv", format=Format.CSV)
    """

    DELTA = "delta"
    CSV = "csv"
    JSON = "json"
    XLSX = "xlsx"
    PARQUET = "parquet"


class UnsupportedFormatError(DomainError, InvalidValue):
    """Raised when no handler of the backend implements a declared file format.

    Args:
        fmt:       Format the pipeline declared.
        supported: Formats the backend registered for this operation.

    Attributes:
        format:    Format the pipeline declared.
        supported: Formats the backend registered, sorted by value.

    Example::

        raise UnsupportedFormatError(Format.XLSX, (Format.CSV, Format.PARQUET))
    """

    def __init__(self, fmt: Format, supported: Iterable[Format]) -> None:
        ordered = tuple(sorted(supported, key=lambda item: item.value))
        names = ", ".join(item.value for item in ordered) or "none"
        super().__init__(
            f"Unsupported format: {fmt.value}. Supported here: {names}.",
            code=ErrorCode.UNSUPPORTED_FORMAT,
        )
        self.format = fmt
        self.supported = ordered
