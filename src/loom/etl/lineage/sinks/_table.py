"""Table-based lineage store using backend writer adapters."""

from __future__ import annotations

from loom.core.errors import InvalidType
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._records import LineageRecord
from loom.etl.lineage.sinks._protocol import LineageWriter


class TableLineageStore:
    """Persist lineage records into backend tables."""

    def __init__(self, writer: LineageWriter, *, database: str = "") -> None:
        self._writer = writer
        self._database = database.strip()

    def write_record(self, record: LineageRecord) -> None:
        """Append *record* to the corresponding table."""
        if not isinstance(record, LineageRecord):
            raise InvalidType(f"TableLineageStore: unrecognised record type {type(record)!r}")
        table = f"{self._database}.{record.table}" if self._database else str(record.table)
        self._writer.write_record(record, TableRef(table))


__all__ = ["TableLineageStore"]
