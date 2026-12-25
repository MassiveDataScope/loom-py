"""Polars target writer implementing _WritePolicy hooks."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Literal

import polars as pl
import pyarrow as pa
from deltalake import write_deltalake

from loom.core.errors import InvalidValue
from loom.core.schema import SchemaMode
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._history import HistorifySpec
from loom.etl.declarative.target._table import (
    AppendSpec,
    MergeSpec,
    ReplaceBySpec,
    UpsertSpec,
)
from loom.etl.engines._merge import SOURCE_ALIAS, TARGET_ALIAS
from loom.etl.engines._write_policy import _PreparedWrite, _WritePolicy
from loom.etl.engines.polars._delete_flag import DeleteFlag
from loom.etl.engines.polars._frame_schema import PolarsFrameSchema
from loom.etl.engines.polars._historify import PolarsHistorifyOps
from loom.etl.engines.polars._schema import (
    DeltaCommit,
    PolarsPhysicalSchema,
    PolarsPhysicalTable,
)
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.lineage._records import WriteContext
from loom.etl.schema._schema import ColumnSchema, StructType
from loom.etl.storage import (
    MissingTablePolicy,
    PathLocation,
    StorageLocator,
)
from loom.etl.storage._config import AuditConfig
from loom.etl.storage._file_locator import FileLocator

from ._file_writer import PolarsFileWriter
from ._streaming import distinct_rows_from_spool, spool_lazy_to_arrow_reader
from .dtype import frame_type_to_polars

_log = logging.getLogger(__name__)
_DELTA_SCHEMA_MODES: dict[SchemaMode, Literal["merge", "overwrite"]] = {
    SchemaMode.OVERWRITE: "overwrite",
    SchemaMode.EVOLVE: "merge",
}
"""delta-rs ``schema_mode`` per Loom mode; STRICT has no entry."""


@dataclass(frozen=True)
class DeltaWriteLog:
    """Log of the writes of one *mode* to the Delta table at *location*."""

    mode: str
    location: PathLocation

    def started(self, rows: int | None) -> None:
        """Log that a write of *rows* rows starts."""
        _log.info(
            ETLEvent.DELTA_WRITE_STARTED,
            extra={ETLKey.MODE: self.mode, ETLKey.URI: self.location.uri, ETLKey.ROWS: rows},
        )

    def committed(self, commit: DeltaCommit) -> None:
        """Log the *commit* the write made."""
        _log.info(
            ETLEvent.DELTA_WRITE_COMMITTED,
            extra={
                ETLKey.MODE: self.mode,
                ETLKey.URI: self.location.uri,
                ETLKey.VERSION: commit.version,
                ETLKey.ROWS: commit.rows,
                ETLKey.FILES: commit.files,
            },
        )

    def committed_last(self, table: PolarsPhysicalTable) -> None:
        """Log the latest commit of *table*, read from its handle after the write.

        A history that cannot be read is logged as a warning with its cause; the
        write it follows stands.
        """
        try:
            commit = table.load_last_commit()
        except Exception:
            _log.warning(
                ETLEvent.DELTA_COMMIT_UNREADABLE,
                extra={ETLKey.MODE: self.mode, ETLKey.URI: self.location.uri},
                exc_info=True,
            )
            return
        self.committed(commit)


class PolarsTargetWriter(_WritePolicy[pl.LazyFrame, pl.DataFrame, PolarsPhysicalTable]):
    """Polars target writer using delta-rs for Delta tables."""

    _dialect = SqlPredicateDialect

    def __init__(
        self,
        locator: StorageLocator,
        *,
        missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
        file_locator: FileLocator | None = None,
        audit_config: AuditConfig | None = None,
    ) -> None:
        super().__init__(
            locator=locator,
            missing_table_policy=missing_table_policy,
            audit_config=audit_config,
            file_locator=file_locator,
        )
        self._file_writer = PolarsFileWriter()

    def append(
        self,
        frame: pl.LazyFrame,
        table_ref: Any,
        params_instance: Any,
        *,
        streaming: bool = False,
    ) -> None:
        """Append frame to table, creating it on first write (``RecordFrameTargetWriter``)."""
        spec = AppendSpec(table_ref=table_ref, schema_mode=SchemaMode.EVOLVE)
        self.write(frame, spec, params_instance, streaming=streaming)

    def _lineage_frame(
        self, rows: list[dict[str, Any]], columns: tuple[ColumnSchema, ...]
    ) -> pl.LazyFrame:
        """The lazy frame of lineage *rows* typed by *columns*."""
        schema = PolarsPhysicalSchema.of_model(StructType.of_columns(columns)).schema
        return pl.from_dicts(rows, schema=schema).lazy()

    def _distinct_rows(self, frame: pl.DataFrame, columns: tuple[str, ...]) -> list[dict[str, Any]]:
        """The distinct rows of *columns* in *frame*."""
        return frame.select(list(columns)).unique().to_dicts()

    def _equals_null_safe(self, column: str, value: Any) -> pl.Expr:
        """*column* equal to *value*, null equal to null."""
        return pl.col(column).eq_missing(value)

    def _physical_table(self, ref: TableRef) -> PolarsPhysicalTable:
        """The physical Delta table at the path of *ref*."""
        return PolarsPhysicalTable(ref, self._locator.locate_path(ref))

    def _physical_of(self, schema: StructType) -> PolarsPhysicalSchema:
        """The Polars schema of the lake *schema*."""
        return PolarsPhysicalSchema.of_model(schema)

    def _row_count_if_cheap(self, frame: pl.DataFrame) -> int | None:
        """Rows in the collected frame."""
        return frame.height

    def _pin_rows(self, frame: pl.DataFrame) -> tuple[pl.DataFrame, bool]:
        """Return the collected frame, which already holds its rows, and whether it has none."""
        return frame, frame.is_empty()

    def _materialize_for_write(self, frame: pl.LazyFrame, streaming: bool) -> pl.DataFrame:
        """Collect lazy frame to DataFrame before Delta write."""
        df = frame.collect(engine="streaming" if streaming else "auto")
        PolarsFrameSchema.of(df).require_storable()
        return df

    def _do_replace_by(
        self,
        frame: pl.LazyFrame,
        table: PolarsPhysicalTable,
        spec: ReplaceBySpec,
        streaming: bool,
    ) -> None:
        """Replace the rows of ``spec.columns`` *frame* holds, spooled when ``spec.streaming``."""
        if not spec.streaming:
            super()._do_replace_by(frame, table, spec, streaming)
            return
        if not table.exists():
            self._create_missing(
                frame,
                table,
                spec=spec,
                streaming=streaming,
                partitions=spec.physical_partitions,
            )
            return
        self._check_physical_partitions(table, spec.physical_partitions)
        aligned = self._align(frame, table, spec)
        PolarsFrameSchema.of(aligned).require_storable()
        self._streaming_replace_by(aligned, table, spec)

    def _streaming_replace_by(
        self,
        frame: pl.LazyFrame,
        table: PolarsPhysicalTable,
        spec: ReplaceBySpec,
    ) -> None:
        """Replace the rows of ``spec.columns`` *frame* holds, streaming it from a spool file."""
        with spool_lazy_to_arrow_reader(frame) as spool:
            rows = distinct_rows_from_spool(spool.spool_path, spec.columns)
            predicate = self._rows_predicate(rows, spec.columns, table.ref)
            if predicate is not None:
                prepared = self._prepared_at_latest_commit(table, spool.reader, spec.schema_mode)
                self._overwrite(prepared, mode=spec.method, predicate=predicate)

    def _create(
        self,
        frame: pl.DataFrame,
        table: PolarsPhysicalTable,
        *,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Create the absent Delta *table* from *frame*.

        A table another writer created since *table* was opened fails the
        create instead of being overwritten. The commit is logged from what
        the create knows: version 0 and the rows of *frame*.
        """
        location = table.location
        missing = tuple(c for c in partitions if c not in frame.columns)
        if missing and frame.is_empty():
            _log.warning(
                ETLEvent.CREATE_SKIPPED_EMPTY,
                extra={ETLKey.URI: location.uri, ETLKey.COLUMNS: list(missing)},
            )
            return
        if missing:
            raise InvalidValue(
                f"_create: partition columns not found in frame schema: "
                f"{list(missing)}. Cannot create a partitioned Delta table."
            )
        if location.is_unity_catalog:
            _log.warning(
                ETLEvent.UNITY_CATALOG_CREATE_UNREGISTERED,
                extra={ETLKey.TABLE: table.ref.ref, ETLKey.URI: location.uri},
            )
        create_log = DeltaWriteLog("create", location)
        create_log.started(frame.height)
        write_deltalake(
            location.uri,
            frame,
            mode="error",
            partition_by=list(partitions) or None,
            storage_options=location.driver_storage_options(),
            **location.write_options.delta_rs_kwargs(),
        )
        create_log.committed(DeltaCommit.first_write(frame.height))

    def _append(self, prepared: _PreparedWrite[pl.DataFrame, PolarsPhysicalTable]) -> None:
        """Append the prepared frame to its stored Delta table."""
        table = prepared.table
        write_log = DeltaWriteLog("append", table.location)
        write_log.started(prepared.frame.height)
        write_deltalake(
            table.delta_table(),
            prepared.frame,
            mode="append",
            schema_mode=_DELTA_SCHEMA_MODES.get(prepared.schema_mode),
            storage_options=table.location.driver_storage_options(),
            **table.location.write_options.delta_rs_kwargs(),
        )
        write_log.committed_last(table)

    def _replace(self, prepared: _PreparedWrite[pl.DataFrame, PolarsPhysicalTable]) -> None:
        """Overwrite the stored Delta table with the prepared frame."""
        self._overwrite(prepared, mode="replace")

    def _replace_where(
        self,
        prepared: _PreparedWrite[pl.DataFrame, PolarsPhysicalTable],
        *,
        predicate: str,
        mode: str,
    ) -> None:
        """Overwrite the stored rows *predicate* matches with the prepared frame."""
        self._overwrite(prepared, mode=mode, predicate=predicate)

    def _overwrite(
        self,
        prepared: _PreparedWrite[pl.DataFrame, PolarsPhysicalTable]
        | _PreparedWrite[pa.RecordBatchReader, PolarsPhysicalTable],
        *,
        mode: str,
        predicate: str | None = None,
    ) -> None:
        """Overwrite the prepared write's table with its rows, only those *predicate* matches.

        Args:
            prepared:  The rows written and the stored table, at the commit its handle holds.
            mode:      The write-mode name the write is logged under.
            predicate: SQL predicate of the replaced rows; ``None`` replaces the whole table.
        """
        table, rows = prepared.table, prepared.frame
        write_log = DeltaWriteLog(mode, table.location)
        write_log.started(rows.height if isinstance(rows, pl.DataFrame) else None)
        write_deltalake(
            table.delta_table(),
            rows,
            mode="overwrite",
            predicate=predicate,
            schema_mode=_DELTA_SCHEMA_MODES.get(prepared.schema_mode),
            storage_options=table.location.driver_storage_options(),
            **table.location.write_options.delta_rs_kwargs(),
        )
        write_log.committed_last(table)

    def _upsert_deleting(
        self,
        frame: pl.LazyFrame,
        table: PolarsPhysicalTable,
        spec: UpsertSpec,
        flag: str,
    ) -> None:
        """Merge the frame, deleting matches whose *flag* column is true.

        The flag column is removed before schema alignment. Rows whose flag
        is true are omitted when the table is created. A null flag is false.
        The source is collected once and aligned as collected, so every flag
        stays on its row.
        """
        delete_flag = DeleteFlag(flag)
        delete_flag.require_usable_in(frame, spec)
        if not table.exists():
            self._create_missing(
                frame.filter(~pl.col(flag).fill_null(False)).drop(flag),
                table,
                spec=spec,
                streaming=False,
                partitions=spec.partitions,
            )
            return
        delete_flag.require_absent_from(table)
        source = frame.collect()
        aligned = self._align(source.drop(flag), table, spec)
        PolarsFrameSchema.of(aligned).require_storable()
        self._warn_when_empty(aligned, table.ref)
        merge_source = aligned.with_columns(source.get_column(flag))
        del source, aligned
        self._merge(self._prepared_at_latest_commit(table, merge_source, spec.schema_mode), spec)

    def _merge(
        self, prepared: _PreparedWrite[pl.DataFrame, PolarsPhysicalTable], spec: MergeSpec
    ) -> None:
        """Merge the prepared frame into its stored Delta table with one MERGE.

        Partition-combo pre-filter, ON predicate and matched update are shared
        by upsert and update; the matched delete comes with a delete flag, and
        the insert of unmatched rows only when ``spec.inserts_unmatched``. A
        MERGE that changes nothing makes no commit, and is logged as unchanged.
        """
        frame, table = prepared.frame, prepared.table
        plan = self._merge_plan(frame, spec, table.ref, tuple(frame.columns))
        write_log = DeltaWriteLog(spec.method, table.location)
        write_log.started(frame.height)
        delta = table.delta_table()
        before = delta.version()
        merger = delta.merge(
            source=frame,
            predicate=plan.predicate,
            source_alias=SOURCE_ALIAS,
            target_alias=TARGET_ALIAS,
            writer_properties=table.location.write_options.writer_properties(),
            commit_properties=table.location.write_options.commit_properties(),
        )
        if plan.matched_delete_predicate is not None:
            merger = merger.when_matched_delete(predicate=plan.matched_delete_predicate)
        merger = merger.when_matched_update(
            updates=plan.update_set, predicate=plan.matched_update_predicate
        )
        if spec.inserts_unmatched:
            merger = merger.when_not_matched_insert(
                updates=plan.insert_values, predicate=plan.not_matched_insert_predicate
            )
        metrics = merger.execute()
        if delta.version() == before:
            _log.info(
                ETLEvent.DELTA_MERGE_UNCHANGED,
                extra={
                    ETLKey.MODE: spec.method,
                    ETLKey.URI: table.location.uri,
                    ETLKey.VERSION: before,
                },
            )
            return
        merged = DeltaCommit(version=delta.version(), operation="MERGE", metrics=metrics)
        write_log.committed(merged)

    def _read_existing_data(
        self,
        table: PolarsPhysicalTable,
        frame: pl.DataFrame,
        spec: HistorifySpec,
    ) -> pl.DataFrame:
        """Read the stored rows at the handle's commit, only the partitions *frame* touches."""
        scan = table.scan()
        if not spec.partition_scope:
            return scan.collect()
        combos = self._distinct_rows(frame, spec.partition_scope)
        matches = self._partition_filter(combos, spec.partition_scope)
        if matches is None:
            return pl.DataFrame(schema=scan.collect_schema())
        return scan.filter(matches).collect()

    def _historify_ops(self) -> PolarsHistorifyOps:
        return PolarsHistorifyOps()

    def _write_file(
        self,
        frame: pl.LazyFrame,
        spec: FileSpec,
        params_instance: Any,
        /,
        *,
        streaming: bool,
    ) -> None:
        """Write to file (CSV, JSON, Parquet), resolving alias and template."""
        resolved = self._resolve_file_spec(spec, params_instance)
        self._file_writer.write(frame, resolved, streaming=streaming)

    def _stamped_columns(self, frame: pl.LazyFrame | pl.DataFrame) -> tuple[ColumnSchema, ...]:
        """The audit columns *frame* carries, so a model schema keeps them."""
        carried = set(frame.collect_schema().names())
        return tuple(column for column in self._audit_config.columns if column.name in carried)

    def _apply_audit_columns(
        self,
        frame: pl.LazyFrame,
        write_ctx: WriteContext | None,
        params_instance: Any,
        audit: AuditConfig,
    ) -> pl.LazyFrame:
        """Inject audit columns into a Polars LazyFrame.

        Skipped when ``audit.enabled`` is ``False`` or ``write_ctx`` is ``None``.
        ``process_run_id`` is only added when it is not ``None`` to avoid
        nullable-column schema drift in Delta tables.

        Args:
            frame:           Incoming lazy frame.
            write_ctx:       Step execution context.
            params_instance: Concrete params; used to resolve ``from_param``.
            audit:           Audit configuration from ``StorageConfig``.

        Returns:
            Frame with audit columns appended, or the original frame unchanged.
        """
        if write_ctx is None:
            return frame
        return frame.with_columns(
            [
                pl.lit(value, dtype=frame_type_to_polars(column.dtype)).alias(column.name)
                for column, value in audit.stamps(write_ctx, params_instance)
            ]
        )


__all__ = ["PolarsTargetWriter"]
