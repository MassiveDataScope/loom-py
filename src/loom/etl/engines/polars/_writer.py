"""Polars target writer implementing _WritePolicy hooks."""

from __future__ import annotations

import contextlib
import logging
from dataclasses import dataclass
from typing import Any, Literal

import polars as pl
import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, WriterProperties, write_deltalake
from deltalake.exceptions import TableNotFoundError
from deltalake.table import TableMerger

from loom.core.errors import InvalidType, InvalidValue
from loom.etl.declarative.target import SchemaMode, UpsertDeleteFlagError
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._history import HistorifySpec
from loom.etl.declarative.target._table import (
    AppendSpec,
    MergeSpec,
    ReplaceBySpec,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.engines._merge import SOURCE_ALIAS, TARGET_ALIAS, MergePlan
from loom.etl.engines._write_policy import _WritePolicy
from loom.etl.engines.polars._historify import PolarsHistorifyOps
from loom.etl.engines.polars._schema import (
    PolarsPhysicalSchema,
    read_delta_physical_schema,
)
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.lineage._records import WriteContext
from loom.etl.schema._schema import ColumnSchema, SchemaError, StructType
from loom.etl.storage import (
    MissingTablePolicy,
    PathRouteResolver,
    PathTarget,
    ResolvedTarget,
    TableLocation,
    TableRouteResolver,
)
from loom.etl.storage._config import AuditConfig
from loom.etl.storage._file_locator import FileLocator
from loom.etl.storage._locator import TableLocator, _as_locator

from ._dtype import frame_type_to_polars
from ._file_writer import PolarsFileWriter
from ._streaming import distinct_rows_from_spool, spool_lazy_to_arrow_reader

_log = logging.getLogger(__name__)
_DELTA_SCHEMA_MODES: dict[SchemaMode, Literal["merge", "overwrite"]] = {
    SchemaMode.OVERWRITE: "overwrite",
    SchemaMode.EVOLVE: "merge",
}
"""delta-rs ``schema_mode`` per Loom mode; STRICT has no entry."""


def _log_write_start(mode: str, location: TableLocation, rows: int | None) -> None:
    _log.info(
        EtlEvent.DELTA_WRITE_STARTED,
        extra={EtlKey.MODE: mode, EtlKey.URI: location.uri, EtlKey.ROWS: rows},
    )


def _open_delta_table(location: TableLocation) -> DeltaTable | None:
    """Open the Delta table at *location*, or return ``None`` when it does not exist."""
    try:
        return DeltaTable(location.uri, storage_options=location.storage_options or None)
    except TableNotFoundError:
        return None


def _last_commit(table: DeltaTable) -> tuple[int, dict[str, Any]]:
    """Return the version of *table* and its latest commit entry (empty without history)."""
    history = table.history(1)
    return table.version(), (history[0] if history else {})


def _log_write_commit(mode: str, location: TableLocation, table: DeltaTable | None = None) -> None:
    """Log the commit a write made, read from *table* or else from the table at *location*.

    A failure to read the commit only drops its version and metrics from the log.
    """
    fields: dict[str, object] = {EtlKey.MODE: mode, EtlKey.URI: location.uri}
    with contextlib.suppress(Exception):
        dt = table if table is not None else _open_delta_table(location)
        if dt is not None:
            version, entry = _last_commit(dt)
            metrics = entry.get("operationMetrics") or {}
            fields |= {
                EtlKey.VERSION: version,
                EtlKey.ROWS: int(metrics.get("numOutputRows", 0)) or None,
                EtlKey.FILES: int(metrics.get("numAddedFiles", 0)) or None,
            }
    _log.info(EtlEvent.DELTA_WRITE_COMMITTED, extra=fields)


@dataclass(frozen=True, slots=True)
class _DeltaMerge:
    """A Delta MERGE built up to its shared matched clauses, on the table it commits to.

    Attributes:
        matched:  The MERGE with its matched clauses; the caller adds the rest.
        plan:     The merge plan the MERGE was built from.
        location: Where the merged table lives.
        table:    The merged table, read back for the commit log.
        mode:     Write-mode label for logging.
    """

    matched: TableMerger
    plan: MergePlan
    location: TableLocation
    table: DeltaTable
    mode: str

    def execute(self, merger: TableMerger) -> None:
        """Run *merger*, this MERGE with its closing clauses, and log the commit it made."""
        merger.execute()
        _log_write_commit(self.mode, self.location, self.table)


def _require_delete_flag(frame: pl.LazyFrame, spec: UpsertSpec, flag: str) -> None:
    """Check that *flag* names a usable boolean column of *frame*.

    Raises:
        UpsertDeleteFlagError: The flag is blank, names an upsert option, is
            missing from *frame*, or is not boolean.
    """
    if not flag.strip():
        raise UpsertDeleteFlagError(flag, "must name a source column")
    conflict = spec.delete_flag_conflict
    if conflict is not None:
        raise UpsertDeleteFlagError(
            flag,
            f"conflicts with {conflict}; the flag column is not written to the target",
        )
    _require_boolean_flag_column(frame.collect_schema(), flag)


def _require_boolean_flag_column(schema: pl.Schema, flag: str) -> None:
    """Check that *schema* has *flag* as a boolean column.

    Raises:
        UpsertDeleteFlagError: *flag* is missing from *schema*, or is not boolean.
    """
    if flag not in schema:
        raise UpsertDeleteFlagError(flag, "is missing from the source frame")
    dtype = schema[flag]
    if dtype.base_type() != pl.Boolean:
        raise UpsertDeleteFlagError(flag, f"must be a boolean column, got {dtype}")


def _require_flag_not_in_target(flag: str, existing: PolarsPhysicalSchema) -> None:
    """Check that the target table has no column named *flag*.

    Raises:
        UpsertDeleteFlagError: The target table already has a column named *flag*.
    """
    if flag in existing.schema:
        raise UpsertDeleteFlagError(
            flag,
            "is also a column of the target table; the flag column is never written, "
            "so name it differently from every target column",
        )


def _check_null_dtype_columns(frame: pl.LazyFrame | pl.DataFrame) -> None:
    """Refuse a frame with a ``Null``-typed column, which Delta Lake cannot store.

    Reads only the frame's schema, so a lazy frame is not executed.

    Raises:
        SchemaError: Naming every ``Null``-typed column and the full frame schema.
    """
    schema = frame.collect_schema()
    null_cols = [name for name, dtype in schema.items() if isinstance(dtype, pl.Null)]
    if not null_cols:
        return
    schema_repr = "\n".join(f"  {n}: {d}" for n, d in schema.items())
    raise SchemaError(
        f"Delta Lake does not support the Null dtype. "
        f"Column(s) with Null dtype: {null_cols}.\n"
        f"Cast each column to its intended type before writing "
        f"(use an explicit schema declaration or .cast() in the pipeline step).\n"
        f"Full frame schema:\n{schema_repr}"
    )


def _require_path_target(target: ResolvedTarget) -> PathTarget:
    """Narrow a resolved target to the path target Polars writes to.

    Raises:
        InvalidType: When the target resolved to a catalog table.
    """
    if isinstance(target, PathTarget):
        return target
    raise InvalidType(
        "PolarsTargetWriter requires path-resolved targets. "
        "Configure routing so catalog refs resolve to PathTarget "
        "(e.g. uc://catalog.schema.table)."
    )


def _delta_properties(location: TableLocation) -> dict[str, Any]:
    """Return the delta-rs writer and commit properties a table location declares."""
    return {
        "writer_properties": WriterProperties(**location.writer) if location.writer else None,
        "commit_properties": CommitProperties(**location.commit) if location.commit else None,
    }


def _delta_write_kwargs(location: TableLocation) -> dict[str, Any]:
    """Return the delta-rs write keyword arguments a table location declares."""
    return {
        "storage_options": location.storage_options or None,
        "configuration": location.delta_config or None,
        "target_file_size": location.target_file_size,
        **_delta_properties(location),
    }


def _overwrite(
    location: TableLocation,
    existing: PolarsPhysicalSchema,
    data: pl.DataFrame | pa.RecordBatchReader,
    *,
    mode: str,
    schema_mode: SchemaMode,
    predicate: str | None = None,
    rows: int | None = None,
) -> None:
    """Overwrite the existing Delta table with *data*, only the rows *predicate* matches.

    Args:
        location:    Where the table lives and how it is written.
        existing:    The physical schema holding the table written.
        data:        The rows written.
        mode:        The write-mode name the write is logged under.
        schema_mode: Schema evolution strategy.
        predicate:   SQL predicate of the replaced rows; ``None`` replaces the whole table.
        rows:        Rows in *data*, logged when known.
    """
    _log_write_start(mode, location, rows)
    table = existing.current_table()
    write_deltalake(
        table,
        data,
        mode="overwrite",
        predicate=predicate,
        schema_mode=_DELTA_SCHEMA_MODES.get(schema_mode),
        **_delta_write_kwargs(location),
    )
    _log_write_commit(mode, location, table)


class PolarsTargetWriter(_WritePolicy[pl.LazyFrame, pl.DataFrame, PolarsPhysicalSchema]):
    """Polars target writer using delta-rs for Delta tables."""

    def __init__(
        self,
        locator: str | TableLocator,
        *,
        route_resolver: TableRouteResolver | None = None,
        missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
        file_locator: FileLocator | None = None,
        audit_config: AuditConfig | None = None,
    ) -> None:
        self._locator = _as_locator(locator)
        super().__init__(
            resolver=route_resolver or PathRouteResolver(self._locator),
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

    def _physical_schema(self, target: ResolvedTarget) -> PolarsPhysicalSchema | None:
        """Open the target's Delta table and read its physical schema; ``None`` when absent."""
        location = _require_path_target(target).location
        return read_delta_physical_schema(location.uri, location.storage_options)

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
        _check_null_dtype_columns(df)
        return df

    def _do_replace_by(
        self,
        frame: pl.LazyFrame,
        target: ResolvedTarget,
        spec: ReplaceBySpec,
        streaming: bool,
    ) -> None:
        if not spec.streaming:
            super()._do_replace_by(frame, target, spec, streaming)
            return
        existing = self._physical_schema(target)
        if existing is None:
            self._create_missing(
                frame,
                target,
                spec=spec,
                streaming=streaming,
                partitions=spec.physical_partitions,
            )
            return
        self._check_physical_partitions(existing, spec.physical_partitions)
        aligned = self._align(frame, existing, spec)
        _check_null_dtype_columns(aligned)
        self._streaming_replace_by(aligned, target, spec, existing)

    def _streaming_replace_by(
        self,
        frame: pl.LazyFrame,
        target: ResolvedTarget,
        spec: ReplaceBySpec,
        existing: PolarsPhysicalSchema,
    ) -> None:
        location = _require_path_target(target).location
        with spool_lazy_to_arrow_reader(frame) as spool:
            rows = distinct_rows_from_spool(spool.spool_path, spec.columns)
            predicate = self._rows_predicate(rows, spec.columns, target)
            if predicate is not None:
                _overwrite(
                    location,
                    existing,
                    spool.reader,
                    mode=spec.method,
                    schema_mode=spec.schema_mode,
                    predicate=predicate,
                )

    def _create(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Create new Delta table."""
        path_target = _require_path_target(target)
        _ = schema_mode
        location = path_target.location
        if partitions:
            missing = tuple(c for c in partitions if c not in frame.columns)
            if missing:
                if frame.is_empty():
                    _log.warning(
                        EtlEvent.CREATE_SKIPPED_EMPTY,
                        extra={EtlKey.URI: location.uri, EtlKey.COLUMNS: list(missing)},
                    )
                    return
                raise InvalidValue(
                    f"_create: partition columns not found in frame schema: "
                    f"{list(missing)}. Cannot create a partitioned Delta table."
                )
        if location.uri.lower().startswith("uc://"):
            _log.warning(
                EtlEvent.UNITY_CATALOG_CREATE_UNREGISTERED,
                extra={EtlKey.TABLE: path_target.logical_ref.ref, EtlKey.URI: location.uri},
            )
        kwargs = _delta_write_kwargs(location)

        _log_write_start("create", location, frame.height)
        if partitions:
            write_deltalake(
                location.uri,
                frame,
                mode="overwrite",
                partition_by=list(partitions),
                schema_mode="overwrite",
                **kwargs,
            )
        else:
            write_deltalake(
                location.uri,
                frame,
                mode="overwrite",
                schema_mode="overwrite",
                **kwargs,
            )
        _log_write_commit("create", location)

    def _append(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
        existing_schema: PolarsPhysicalSchema,
    ) -> None:
        """Append to the existing Delta table *existing_schema* holds."""
        location = _require_path_target(target).location
        _log_write_start("append", location, frame.height)
        table = existing_schema.current_table()
        write_deltalake(
            table,
            frame,
            mode="append",
            schema_mode=_DELTA_SCHEMA_MODES.get(schema_mode),
            **_delta_write_kwargs(location),
        )
        _log_write_commit("append", location, table)

    def _replace(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
        existing_schema: PolarsPhysicalSchema,
    ) -> None:
        """Overwrite the existing Delta table *existing_schema* holds."""
        _overwrite(
            _require_path_target(target).location,
            existing_schema,
            frame,
            mode="replace",
            schema_mode=schema_mode,
            rows=frame.height,
        )

    def _replace_where(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        *,
        predicate: str,
        mode: str,
        schema_mode: SchemaMode,
        existing_schema: PolarsPhysicalSchema,
    ) -> None:
        """Overwrite the rows *predicate* matches with *frame*."""
        _overwrite(
            _require_path_target(target).location,
            existing_schema,
            frame,
            mode=mode,
            schema_mode=schema_mode,
            predicate=predicate,
            rows=frame.height,
        )

    def _upsert(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        *,
        spec: UpsertSpec,
        existing_schema: PolarsPhysicalSchema,
    ) -> None:
        """Merge frame into the table *existing_schema* holds: update matches, insert the rest."""
        merge = self._matched_update_merge(frame, target, spec, existing_schema, mode="upsert")
        plan = merge.plan
        if plan.not_matched_insert_predicate is None:
            merge.execute(merge.matched.when_not_matched_insert(updates=plan.insert_values))
        else:
            merge.execute(
                merge.matched.when_not_matched_insert(
                    updates=plan.insert_values,
                    predicate=plan.not_matched_insert_predicate,
                )
            )

    def _upsert_deleting(
        self,
        frame: pl.LazyFrame,
        target: ResolvedTarget,
        spec: UpsertSpec,
        flag: str,
    ) -> None:
        """Merge the frame, deleting matches whose *flag* column is true.

        The flag column is removed before schema alignment. Rows whose flag
        is true are omitted when the table is created. A null flag is false.
        The source is collected once and aligned as collected, so every flag
        stays on its row.
        """
        _require_delete_flag(frame, spec, flag)
        existing = self._physical_schema(target)
        if existing is None:
            self._create_missing(
                frame.filter(~pl.col(flag).fill_null(False)).drop(flag),
                target,
                spec=spec,
                streaming=False,
                partitions=spec.partitions,
            )
            return
        _require_flag_not_in_target(flag, existing)
        source = frame.collect()
        aligned = self._align(source.drop(flag), existing, spec)
        _check_null_dtype_columns(aligned)
        self._warn_when_empty(aligned, target)
        merge_source = aligned.with_columns(source.get_column(flag))
        del source, aligned
        self._upsert(merge_source, target, spec=spec, existing_schema=existing)

    def _update(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        *,
        spec: UpdateSpec,
        existing_schema: PolarsPhysicalSchema,
    ) -> None:
        """Merge frame into the table *existing_schema* holds with a matched-only Delta MERGE.

        No ``when_not_matched_insert`` clause is emitted, so unmatched source
        rows are ignored and the MERGE inserts zero rows by construction.
        """
        merge = self._matched_update_merge(frame, target, spec, existing_schema, mode="update")
        merge.execute(merge.matched)

    def _matched_update_merge(
        self,
        frame: pl.DataFrame,
        target: ResolvedTarget,
        spec: MergeSpec,
        existing: PolarsPhysicalSchema,
        *,
        mode: str,
    ) -> _DeltaMerge:
        """Build the Delta MERGE into the table *existing* holds, up to ``when_matched_update``.

        Both :meth:`_upsert` and :meth:`_update` start from the same merge:
        partition-combo pre-filter, ON predicate, and the matched-update
        column map.  The caller chains its remaining clauses and executes.

        Args:
            frame:    Materialised source frame.
            target:   Resolved path target.
            spec:     Upsert or update spec.
            existing: The physical schema holding the merged table.
            mode:     Write-mode label for logging.
        """
        location = _require_path_target(target).location
        merge_plan = self._merge_plan(frame, spec, target, tuple(frame.columns))
        _log_write_start(mode, location, frame.height)
        table = existing.current_table()
        merger = table.merge(
            source=frame,
            predicate=merge_plan.predicate,
            source_alias=SOURCE_ALIAS,
            target_alias=TARGET_ALIAS,
            **_delta_properties(location),
        )
        if merge_plan.matched_delete_predicate is None:
            merger = merger.when_matched_update(updates=merge_plan.update_set)
        else:
            merger = merger.when_matched_delete(
                predicate=merge_plan.matched_delete_predicate
            ).when_matched_update(
                updates=merge_plan.update_set,
                predicate=merge_plan.matched_update_predicate,
            )
        return _DeltaMerge(
            matched=merger, plan=merge_plan, location=location, table=table, mode=mode
        )

    def _read_existing_data(
        self,
        target: ResolvedTarget,
        frame: pl.DataFrame,
        spec: HistorifySpec,
        *,
        existing_schema: PolarsPhysicalSchema,
    ) -> pl.DataFrame:
        scan = pl.scan_delta(existing_schema.current_table())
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
