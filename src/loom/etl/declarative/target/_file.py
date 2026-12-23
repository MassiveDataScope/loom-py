"""FILE target variant spec.

Internal module — import from :mod:`loom.etl.declarative.target`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from loom.etl.declarative._format import Format
from loom.etl.declarative._located import LocatedSpec
from loom.etl.declarative._write_options import WriteOptions
from loom.etl.event import ETLKey


@dataclass(frozen=True)
class FileSpec(LocatedSpec):
    """Write result to a file path (CSV, JSON, Parquet, XLSX).

    The write mode is always full-replace (overwrite).

    Args:
        path:          Literal file path/template, or logical alias when
                       ``is_alias=True``.
        format:        Output format.
        is_alias:      When ``True``, *path* is a logical alias resolved via
                       :class:`~loom.etl.storage.FileLocator` at runtime.
                       Set automatically by
                       :meth:`~loom.etl.declarative.target.IntoFile.from_alias`.
        write_options: Format-specific options (e.g.
                       :class:`~loom.etl.declarative.CsvWriteOptions`).
    """

    ALIAS_CONSTRUCTOR: ClassVar[str] = "IntoFile.from_alias"
    location_key: ClassVar[ETLKey | None] = ETLKey.URI

    path: str
    format: Format
    is_alias: bool = False
    write_options: WriteOptions | None = None

    @property
    def location(self) -> str:
        """The path or alias as declared."""
        return self.path
