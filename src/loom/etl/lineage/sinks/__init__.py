"""Persistence sinks for ETL lineage records."""

from loom.etl.lineage.sinks._protocol import LineageStore, LineageWriter
from loom.etl.lineage.sinks._table import TableLineageStore

__all__ = [
    "LineageStore",
    "LineageWriter",
    "TableLineageStore",
]
