"""Persistence contracts for lineage records."""

from __future__ import annotations

from typing import Protocol

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._records import LineageRecord


class LineageStore(Protocol):
    """Protocol for persisting lineage records."""

    def write_record(self, record: LineageRecord) -> None:
        """Persist one completed lineage record."""


class LineageWriter(Protocol):
    """Persist one lineage record into a table destination."""

    def write_record(self, record: LineageRecord, table_ref: TableRef, /) -> None:
        """Write *record* to *table_ref*."""


__all__ = ["LineageStore", "LineageWriter"]
