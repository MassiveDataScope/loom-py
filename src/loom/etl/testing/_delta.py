"""Delta root of a ``PolarsStepRunner(delta_root=...)``: real reader and writer on one root."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.declarative.target import MergeSpec, ReplaceSpec, SchemaMode, TargetSpec
from loom.etl.engines.polars import PolarsSourceReader, PolarsTargetWriter
from loom.etl.engines.polars._schema import PolarsPhysicalTable
from loom.etl.storage import MissingTablePolicy, PathTarget, PrefixLocator
from loom.etl.testing._result import MergeMetrics

_MERGE = "MERGE"


class _DeltaRoot:
    """One local Delta root whose tables are read and written as production does.

    :meth:`write` is a target writer: it delegates to the real
    :class:`PolarsTargetWriter` and keeps, in :attr:`last_merge`, what the
    MERGE of an upsert or update applied.

    Args:
        root: Local directory holding the tables, e.g. pytest's ``tmp_path``.
    """

    def __init__(self, root: str | Path) -> None:
        self._root = str(root)
        self._locator = PrefixLocator(self._root)
        self.reader = PolarsSourceReader(self._root)
        self.writer = PolarsTargetWriter(self._root, missing_table_policy=MissingTablePolicy.CREATE)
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
        table = self._merged_table(spec)
        version_before = None if table is None else table.load_last_commit()[0]
        self.writer.write(frame, spec, params_instance, streaming=streaming, write_ctx=write_ctx)
        self.last_merge = None
        if table is not None and version_before is not None:
            self.last_merge = _merge_since(table, version_before)

    def _merged_table(self, spec: TargetSpec) -> PolarsPhysicalTable | None:
        """The existing table an upsert or update *spec* merges into, opened once; else ``None``.

        A MERGE that changes nothing commits nothing, so the version read
        before the write tells it apart from a MERGE that committed.
        """
        if not isinstance(spec, MergeSpec):
            return None
        table = PolarsPhysicalTable(
            PathTarget(spec.table_ref, self._locator.locate(spec.table_ref))
        )
        return table if table.exists() else None


def _merge_since(table: PolarsPhysicalTable, version_before: int) -> MergeMetrics | None:
    """What the MERGE committed to *table* after *version_before*; zeros when it committed nothing.

    ``None`` when the latest commit is not a MERGE.
    """
    table.refresh()
    version, commit = table.load_last_commit()
    if version == version_before:
        return MergeMetrics(inserted=0, updated=0, deleted=0)
    if commit.get("operation") != _MERGE:
        return None
    return _merge_metrics(commit.get("operationMetrics") or {})


def _merge_metrics(metrics: dict[str, Any]) -> MergeMetrics:
    """Read delta-rs MERGE ``operationMetrics`` (snake_case keys)."""
    return MergeMetrics(
        inserted=int(metrics.get("num_target_rows_inserted", 0)),
        updated=int(metrics.get("num_target_rows_updated", 0)),
        deleted=int(metrics.get("num_target_rows_deleted", 0)),
    )
