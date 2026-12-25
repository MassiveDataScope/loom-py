"""Polars reader of Delta tables."""

from __future__ import annotations

from typing import Any

import polars as pl

from loom.core.errors import InvalidType
from loom.etl.declarative.source import SourceSpec, TableSourceSpec
from loom.etl.ports import SourceReader
from loom.etl.storage._locator import StorageLocator

from ._declared_read import PolarsDeclaredRead


class PolarsTableReader(SourceReader):
    """Read the Delta tables of the lake.

    Args:
        locator: Where each table is stored.
    """

    def __init__(self, locator: StorageLocator) -> None:
        self._locator = locator

    def read(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Scan the Delta table of *spec*.

        Args:
            spec: Compiled table source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy frame of the table.

        Raises:
            InvalidType: When *spec* is not a table source.
        """
        if not isinstance(spec, TableSourceSpec):
            raise InvalidType(
                f"PolarsSourceReader does not support source kind {spec.kind!r}. "
                "TEMP sources are handled by TempStore."
            )
        location = self._locator.locate_path(spec.table_ref)
        frame = pl.scan_delta(location.uri, storage_options=location.driver_storage_options())
        return PolarsDeclaredRead.of(spec, params_instance).apply(frame)


__all__ = ["PolarsTableReader"]
