"""Delta root of a ``PolarsStepRunner(delta_root=...)``: real reader and writer on one root."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl

from loom.connections.aws import AwsClients
from loom.core.schema import SchemaMode
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.declarative.target import MergeSpec, ReplaceSpec, TargetSpec
from loom.etl.engines.polars._connectors import DeltaConnector
from loom.etl.engines.polars._file_reader import PolarsFileReader
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.engines.polars._schema import DeltaCommit, PolarsPhysicalTable
from loom.etl.engines.polars._table_reader import PolarsTableReader
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.engines.polars.engine import PolarsRunBackends
from loom.etl.storage import (
    MissingTablePolicy,
    PathLocation,
    StorageConfig,
    StorageLocator,
)
from loom.etl.testing._result import MergeMetrics


class _DeltaRoot:
    """One local Delta root whose tables are read and written as production does.

    :meth:`write` is a target writer: it delegates to the real
    :class:`PolarsTargetWriter` and keeps, in :attr:`last_merge`, what the
    MERGE of an upsert or update applied.

    Args:
        root: Local directory holding the tables, e.g. pytest's ``tmp_path``.
    """

    def __init__(self, root: str | Path) -> None:
        self._locator = StorageLocator(PathLocation(str(root)))
        self.writer = PolarsTargetWriter(
            self._locator, missing_table_policy=MissingTablePolicy.CREATE
        )
        connectors = PolarsRunBackends(StorageConfig(), AwsClients()).connectors(
            DeltaConnector(PolarsTableReader(self._locator), self.writer)
        )
        self.reader = PolarsSourceReader(connectors, PolarsFileReader())
        self.last_merge: MergeMetrics | None = None

    def seed(self, ref: str, frame: pl.LazyFrame) -> None:
        """Write *frame* as the whole content of table *ref*, creating it if missing."""
        spec = ReplaceSpec(table_ref=TableRef(ref), schema_mode=SchemaMode.OVERWRITE)
        self.writer.write(frame, spec, None)

    def read(self, ref: str) -> pl.DataFrame:
        """Return the current content of table *ref*."""
        spec = TableSourceSpec(alias=ref, table_ref=TableRef(ref))
        return self.reader.read(spec, None).collect()

    def write(
        self,
        frame: Any,
        spec: TargetSpec,
        params_instance: Any,
        *,
        streaming: bool = False,
        write_ctx: Any = None,
    ) -> None:
        """Write with the real writer, recording the MERGE metrics of an upsert or update.

        :attr:`last_merge` is ``None`` when the target is not an upsert or
        update, or when the table did not exist and this write created it.
        """
        self.last_merge = None
        table = self._merged_table(spec)
        before = table.load_last_commit() if table is not None else None
        self.writer.write(frame, spec, params_instance, streaming=streaming, write_ctx=write_ctx)
        if table is not None and before is not None:
            self._record_merge(table, before)

    def _record_merge(self, table: PolarsPhysicalTable, before: DeltaCommit) -> None:
        """Keep in :attr:`last_merge` what the MERGE applied to *table* since commit *before*.

        A MERGE that changes nothing commits nothing, so an unchanged commit
        reads as zeros; a commit that is not a MERGE records nothing.
        """
        table.refresh()
        after = table.load_last_commit()
        if after.version == before.version:
            self.last_merge = MergeMetrics(inserted=0, updated=0, deleted=0)
        elif after.operation == "MERGE":
            self.last_merge = MergeMetrics(
                inserted=int(after.metrics.get("num_target_rows_inserted", 0)),
                updated=int(after.metrics.get("num_target_rows_updated", 0)),
                deleted=int(after.metrics.get("num_target_rows_deleted", 0)),
            )

    def _merged_table(self, spec: TargetSpec) -> PolarsPhysicalTable | None:
        """The existing table an upsert or update *spec* merges into, at its current commit.

        Returns:
            ``None`` when *spec* is not a merge or the table does not exist.
        """
        if not isinstance(spec, MergeSpec):
            return None
        ref = spec.table_ref
        table = PolarsPhysicalTable(ref, self._locator.locate_path(ref))
        return table if table.exists() else None
