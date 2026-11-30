"""Delta root of a ``PolarsStepRunner(delta_root=...)``: real reader and writer on one root."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl

from loom.core.model.redaction import Dsn
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.declarative.target import MergeSpec, ReplaceSpec, SchemaMode, TargetSpec
from loom.etl.engines.polars import PolarsSourceReader, PolarsTargetWriter
from loom.etl.engines.polars._schema import DeltaCommit, PolarsPhysicalTable
from loom.etl.storage import MissingTablePolicy, StorageLocator, TablePathConfig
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
        self._locator = StorageLocator.under(TablePathConfig(uri=Dsn(str(root))))
        self.reader = PolarsSourceReader(self._locator)
        self.writer = PolarsTargetWriter(
            self._locator, missing_table_policy=MissingTablePolicy.CREATE
        )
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
        if table is None or before is None:
            return
        table.refresh()
        self.last_merge = _merge_metrics(before, table.load_last_commit())

    def _merged_table(self, spec: TargetSpec) -> PolarsPhysicalTable | None:
        """The existing table an upsert or update *spec* merges into; else ``None``.

        The table is opened here, apart from the writer's own open, because
        its version before the write is what tells a MERGE that changed
        nothing, and so committed nothing, from one that committed.
        """
        if not isinstance(spec, MergeSpec):
            return None
        ref = spec.table_ref
        table = PolarsPhysicalTable.of(ref, self._locator.locate_table(ref))
        return table if table.exists() else None


def _merge_metrics(before: DeltaCommit, after: DeltaCommit) -> MergeMetrics | None:
    """What a MERGE applied between two commits of one table, from delta-rs metrics.

    A MERGE that changes nothing commits nothing, so the same commit before
    and after reads as zeros.

    Returns:
        The rows the MERGE applied, or ``None`` when *after* is not a MERGE.
    """
    if after.version == before.version:
        return MergeMetrics(inserted=0, updated=0, deleted=0)
    if after.operation != "MERGE":
        return None
    return MergeMetrics(
        inserted=int(after.metrics.get("num_target_rows_inserted", 0)),
        updated=int(after.metrics.get("num_target_rows_updated", 0)),
        deleted=int(after.metrics.get("num_target_rows_deleted", 0)),
    )
