"""Shared write policy via Template Method pattern.

This module provides the base class for all backend-specific target writers.
It implements the common "check-exists → create OR align+write" policy,
while delegating backend-specific operations to abstract hooks.
"""

from __future__ import annotations

import logging
import operator
from abc import abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from functools import reduce
from typing import TYPE_CHECKING, Any, Generic, Protocol, TypeVar, cast

from loom.core.errors import InternalError, InvalidType, InvalidValue
from loom.etl.declarative.target import (
    AppendSpec,
    ClientSpec,
    EmptyReplaceError,
    FileSpec,
    MergeSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    SchemaMode,
    TableSpec,
    TargetSpec,
    TempFanInSpec,
    TempSpec,
    UnsupportedUpsertDeleteFlagError,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._history import HistorifyRepairReport, HistorifySpec
from loom.etl.engines._historify import HistorifyOps, scd2_transform
from loom.etl.engines._merge import MergePlan
from loom.etl.engines._path_template import resolve_file_uri
from loom.etl.engines._predicate import partition_predicate, predicate_to_sql
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.lineage._records import LineageRecord, get_lineage_schema
from loom.etl.ports.contracts import TargetWriter
from loom.etl.schema._schema import ColumnSchema, SchemaNotFoundError, StructType
from loom.etl.storage._config import AuditConfig, MissingTablePolicy
from loom.etl.storage._file_locator import FileLocator
from loom.etl.storage.routing import ResolvedTarget, TableRouteResolver

if TYPE_CHECKING:
    from loom.etl.lineage._records import WriteContext

_log = logging.getLogger(__name__)

InputFrameT = TypeVar("InputFrameT")
WriteFrameT = TypeVar("WriteFrameT")
FrameT = TypeVar("FrameT")


class PhysicalSchema(Protocol):
    """The schema of a table as an engine reads and writes it, which a frame aligns to."""

    def align(self, frame: Any, mode: SchemaMode) -> Any:
        """Align *frame* with this schema under *mode*."""
        ...


PhysicalSchemaT = TypeVar("PhysicalSchemaT", bound=PhysicalSchema)


@dataclass(frozen=True, slots=True)
class _PreparedWrite(Generic[WriteFrameT, PhysicalSchemaT]):
    """A write-ready frame aligned to the schema of an already existing table.

    Attributes:
        frame:           Materialised frame, aligned to ``existing_schema``.
        existing_schema: Physical schema read from the destination table.
    """

    frame: WriteFrameT
    existing_schema: PhysicalSchemaT


def _ensure_can_create_missing_table(
    *,
    target: ResolvedTarget,
    schema_mode: SchemaMode,
    missing_table_policy: MissingTablePolicy,
) -> None:
    """Validate whether the write path may create a missing destination table."""
    if _can_create_missing_table(
        schema_mode=schema_mode, missing_table_policy=missing_table_policy
    ):
        return
    advice = _missing_table_advice(missing_table_policy)
    raise SchemaNotFoundError(f"Destination table does not yet exist: {target}. {advice}")


def _missing_table_advice(missing_table_policy: MissingTablePolicy) -> str:
    """Return the ways to create a missing table that work under *missing_table_policy*."""
    if missing_table_policy is MissingTablePolicy.ERROR:
        return (
            "storage.missing_table_policy='error' never creates it: "
            "set storage.missing_table_policy='create' "
            "(or 'schema_mode' with SchemaMode.OVERWRITE), or create the table first."
        )
    return "Use SchemaMode.OVERWRITE or set storage.missing_table_policy='create'."


def _can_create_missing_table(
    *,
    schema_mode: SchemaMode,
    missing_table_policy: MissingTablePolicy,
) -> bool:
    """Return ``True`` when table creation is allowed for missing destination."""
    if missing_table_policy is MissingTablePolicy.ERROR:
        return False
    return missing_table_policy is MissingTablePolicy.CREATE or schema_mode is SchemaMode.OVERWRITE


class _WritePolicy(TargetWriter, Generic[InputFrameT, WriteFrameT, PhysicalSchemaT]):
    """Base class for backend-specific target writers using Template Method pattern.

    Implements the shared write policy:
    1. Check if target exists
    2. If not exists → validate can create → create
    3. If exists → align schema → materialize → write

    Backend subclasses implement the hooks (_physical_schema, _append, etc.).
    """

    def __init__(
        self,
        *,
        resolver: TableRouteResolver,
        missing_table_policy: MissingTablePolicy,
        audit_config: AuditConfig | None = None,
        file_locator: FileLocator | None = None,
    ) -> None:
        self._resolver = resolver
        self._missing_table_policy = missing_table_policy
        self._audit_config: AuditConfig = audit_config or AuditConfig()
        self._file_locator = file_locator

    def build_lineage_frame(self, records: Sequence[LineageRecord], /) -> InputFrameT:
        """Convert a batch of lineage records of one type into a frame of their schema.

        Raises:
            InvalidValue: *records* is empty.
            InvalidType: *records* mixes record types.
        """
        if not records:
            raise InvalidValue(
                f"{type(self).__name__}.build_lineage_frame requires at least one record."
            )
        record_type = type(records[0])
        if any(type(record) is not record_type for record in records):
            raise InvalidType(
                f"{type(self).__name__}.build_lineage_frame requires homogeneous record "
                "types per batch."
            )
        rows = [record.to_row() for record in records]
        return self._lineage_frame(rows, get_lineage_schema(record_type))

    def write(
        self,
        frame: InputFrameT,
        spec: TargetSpec,
        params_instance: Any,
        /,
        *,
        streaming: bool = False,
        write_ctx: WriteContext | None = None,
    ) -> None:
        """Write frame according to spec.

        Args:
            frame:           Input frame from the step execute() result.
            spec:            Compiled target specification.
            params_instance: Concrete params for the current run.
            streaming:       Hint for lazy backends to use streaming collect.
            write_ctx:       Execution context for audit-column injection.
                             ``None`` disables audit columns for this write.
        """
        if isinstance(spec, FileSpec):
            self._write_file(frame, spec, params_instance, streaming=streaming)
            return
        if isinstance(spec, (TempSpec, TempFanInSpec)):
            raise InternalError(
                f"{type(self).__name__} does not support temp targets; "
                "TEMP writes are handled by CheckpointStore in ETLExecutor."
            )
        if isinstance(spec, ClientSpec):
            raise InternalError(
                f"{type(self).__name__} does not support client targets. "
                "ClientStep execution is handled by ETLExecutor before write() is called. "
                "This is an internal error — ClientSpec should never reach write()."
            )

        frame = self._apply_audit_columns(frame, write_ctx, params_instance, self._audit_config)
        target = self._resolver.resolve(spec.table_ref)
        self._log_model_schema(spec)
        self._dispatch_table_write(frame, target, spec, params_instance, streaming)

    def _dispatch_table_write(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: TargetSpec,
        params_instance: Any,
        streaming: bool,
    ) -> None:
        """Route a table write to the policy method of the spec's write mode."""
        match spec:
            case AppendSpec():
                self._do_append(frame, target, spec, streaming)
            case ReplaceSpec():
                self._do_replace(frame, target, spec, streaming)
            case ReplaceBySpec():
                self._do_replace_by(frame, target, spec, streaming)
            case ReplacePartitionValuesSpec():
                self._do_replace_partition_values(frame, target, spec, params_instance, streaming)
            case ReplaceWhereSpec():
                self._do_replace_where(frame, target, spec, params_instance, streaming)
            case UpsertSpec():
                self._do_upsert(frame, target, spec, streaming)
            case UpdateSpec():
                self._do_update(frame, target, spec, streaming)
            case HistorifySpec():
                self._do_historify(frame, target, spec, params_instance)
            case _:
                raise InternalError(f"Unsupported target spec: {type(spec)!r}")

    def _prepare_write(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        *,
        spec: TableSpec,
        streaming: bool,
        create_partitions: tuple[str, ...] = (),
        physical_partitions: tuple[str, ...] = (),
        allow_empty: bool = True,
    ) -> _PreparedWrite[WriteFrameT, PhysicalSchemaT] | None:
        """Run the shared policy up to the point where the write mode differs.

        The policy is the same for every mode that may create its destination:
        read the physical schema; when the table is absent, check that creating
        it is allowed and create it from *frame*; when it is present, align
        *frame* to it and materialise the result. A spec with a model aligns
        and creates to the model's schema instead of the physical one.

        Args:
            frame:                       Input frame for the write.
            target:                      Resolved destination.
            spec:                        Table spec of the write; carries the
                                         schema mode and the optional model.
            streaming:                   Hint for lazy backends to stream the
                                         materialisation.
            create_partitions:           Partition columns for the created
                                         table; empty for unpartitioned modes.
            physical_partitions:         Partition columns the existing table
                                         must physically carry; empty skips
                                         that check.
            allow_empty:                 When ``False``, raise
                                         :class:`EmptyReplaceError` for a
                                         frame with no rows, before the table
                                         is created or written.

        Returns:
            The prepared write when the table already exists and the caller
            must still issue its mode-specific write, or ``None`` when the
            table was absent and has just been created from *frame*. A caller
            passing ``allow_empty=False`` must ``_release_pinned(prepared.frame)``.
        """
        existing = self._physical_schema(target)
        if existing is None:
            self._create_missing(
                frame,
                target,
                spec=spec,
                streaming=streaming,
                partitions=create_partitions,
                allow_empty=allow_empty,
            )
            return None
        self._check_physical_partitions(target, physical_partitions)
        aligned = self._align(frame, existing, spec)
        return _PreparedWrite(
            frame=self._materialize_checked(aligned, target, streaming, allow_empty=allow_empty),
            existing_schema=existing,
        )

    def _create_missing(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        *,
        spec: TableSpec,
        streaming: bool,
        partitions: tuple[str, ...] = (),
        allow_empty: bool = True,
    ) -> None:
        """Create the absent destination table from *frame*.

        A spec with a model creates the table with the model's types.

        Raises:
            SchemaNotFoundError: The schema mode and the missing-table policy
                do not allow creating the table.
            EmptyReplaceError: *allow_empty* is ``False`` and *frame* has no rows.
        """
        _ensure_can_create_missing_table(
            target=target,
            schema_mode=spec.schema_mode,
            missing_table_policy=self._missing_table_policy,
        )
        frame = self._align(frame, None, spec)
        materialized = self._materialize_checked(frame, target, streaming, allow_empty=allow_empty)
        try:
            self._create(
                materialized,
                target,
                schema_mode=spec.schema_mode,
                partitions=partitions,
            )
        finally:
            if not allow_empty:
                self._release_pinned(materialized)

    def _do_append(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: AppendSpec,
        streaming: bool,
    ) -> None:
        """Append policy: check exists → create OR align → write."""
        prepared = self._prepare_write(frame, target, spec=spec, streaming=streaming)
        if prepared is None:
            return
        self._append(prepared.frame, target, schema_mode=spec.schema_mode)

    def _do_replace(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: ReplaceSpec,
        streaming: bool,
    ) -> None:
        """Replace policy: check exists → create OR align → write."""
        prepared = self._prepare_write(
            frame,
            target,
            spec=spec,
            streaming=streaming,
            allow_empty=spec.allow_empty,
        )
        if prepared is None:
            return
        try:
            self._replace(prepared.frame, target, schema_mode=spec.schema_mode)
        finally:
            if not spec.allow_empty:
                self._release_pinned(prepared.frame)

    def _do_replace_by(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: ReplaceBySpec,
        streaming: bool,
    ) -> None:
        """Replace-by policy: check exists → create OR check partitions, align → write."""
        prepared = self._prepare_write(
            frame,
            target,
            spec=spec,
            streaming=streaming,
            create_partitions=spec.physical_partitions,
            physical_partitions=spec.physical_partitions,
        )
        if prepared is None:
            return
        self._replace_rows_of(
            prepared.frame,
            target,
            spec.columns,
            mode=spec.method,
            schema_mode=spec.schema_mode,
        )

    def _do_replace_partition_values(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: ReplacePartitionValuesSpec,
        params_instance: Any,
        streaming: bool,
    ) -> None:
        """Partition-value policy: resolve the row → check exists → create OR align → write."""
        predicate = partition_predicate(
            [spec.partition_row(params_instance)], spec.physical_partitions
        )
        self._replace_matching(
            frame, target, spec, predicate, streaming, partitions=spec.physical_partitions
        )

    def _replace_rows_of(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        columns: tuple[str, ...],
        *,
        mode: str,
        schema_mode: SchemaMode,
    ) -> None:
        """Replace the rows whose values of *columns* appear in *frame*, nulls included."""
        predicate = self._rows_predicate(self._distinct_rows(frame, columns), columns, target)
        if predicate is not None:
            self._replace_by(
                frame,
                target,
                columns=columns,
                predicate=predicate,
                mode=mode,
                schema_mode=schema_mode,
            )

    def _rows_predicate(
        self, rows: list[dict[str, Any]], columns: tuple[str, ...], target: ResolvedTarget
    ) -> str | None:
        """The predicate replacing the distinct *rows* of *columns*, ``None`` when there are none.

        A write with no rows replaces nothing, which is logged.
        """
        if not rows:
            _log.warning(
                EtlEvent.REPLACE_PARTITIONS_EMPTY, extra={EtlKey.TABLE: target.logical_ref.ref}
            )
            return None
        return partition_predicate(rows, columns)

    def _physical_partition_columns(self, target: ResolvedTarget) -> tuple[str, ...] | None:
        """The table's physical partition columns, or ``None`` when the backend cannot tell.

        ``None`` makes a physical-partition write refuse rather than guess.
        """
        return None

    def _check_physical_partitions(
        self, target: ResolvedTarget, partitions: tuple[str, ...]
    ) -> None:
        """Refuse a write whose *partitions* the table is not physically partitioned by.

        Raises:
            InvalidValue: The backend cannot tell the table's partitioning, or
                the table lacks one of *partitions*.
        """
        if not partitions:
            return
        physical = self._physical_partition_columns(target)
        if physical is None:
            raise InvalidValue(
                "replace_partitions: backend cannot verify the physical partitioning of "
                "the target. Use replace_by, or a backend that exposes partition metadata."
            )
        missing = [col for col in partitions if col not in physical]
        if missing:
            raise InvalidValue(
                "replace_partitions: the target table is partitioned by "
                f"{list(physical) or 'nothing'} but the write asked for {list(partitions)} "
                f"(missing: {missing}). For value-based replacement on these columns "
                f"use replace_by instead."
            )

    def _do_replace_where(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: ReplaceWhereSpec,
        params_instance: Any,
        streaming: bool,
    ) -> None:
        """Replace where policy: compile predicate → check exists → create OR align → write."""
        predicate = predicate_to_sql(spec.replace_predicate, params_instance)
        self._replace_matching(frame, target, spec, predicate, streaming)

    def _replace_matching(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: ReplacePartitionValuesSpec | ReplaceWhereSpec,
        predicate: str,
        streaming: bool,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Replace the rows *predicate* matches, on a table physically partitioned by *partitions*.

        A missing table is created partitioned by *partitions*.
        """
        prepared = self._prepare_write(
            frame,
            target,
            spec=spec,
            streaming=streaming,
            create_partitions=partitions,
            physical_partitions=partitions,
        )
        if prepared is None:
            return
        self._replace_where(
            prepared.frame,
            target,
            predicate=predicate,
            mode=spec.method,
            schema_mode=spec.schema_mode,
        )

    def _do_upsert(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: UpsertSpec,
        streaming: bool,
    ) -> None:
        """Upsert policy: check exists → create OR align+write.

        A spec with ``delete_flag`` set is handled by :meth:`_upsert_deleting`.
        The default implementation refuses that spec.
        """
        if spec.delete_flag is not None:
            self._upsert_deleting(frame, target, spec, spec.delete_flag)
            return
        prepared = self._prepare_write(
            frame,
            target,
            spec=spec,
            streaming=False,
            create_partitions=spec.partitions,
        )
        if prepared is None:
            return
        self._upsert(
            prepared.frame,
            target,
            spec=spec,
            existing_schema=prepared.existing_schema,
        )

    def _upsert_deleting(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: UpsertSpec,
        flag: str,
    ) -> None:
        """Delete matched rows whose *flag* column is true, and upsert the rest.

        Raises:
            UnsupportedUpsertDeleteFlagError: This writer does not implement
                ``delete_flag``.
        """
        _ = (frame, target, spec)
        raise UnsupportedUpsertDeleteFlagError(type(self).__name__, flag)

    def _do_update(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: UpdateSpec,
        streaming: bool,
    ) -> None:
        """Update policy: require exists → align+write.

        Unlike :meth:`_do_upsert` there is no creation path: an update-only
        MERGE against a missing table has nothing to update, and creating the
        table from the frame would insert every row — exactly what this mode
        exists to prevent.
        """
        existing = self._physical_schema(target)
        if existing is None:
            raise SchemaNotFoundError(
                f"Destination table does not exist: {target}. "
                "update() never inserts, so it cannot create the table — "
                "create it first with append/replace/upsert."
            )
        aligned = self._align(frame, existing, spec)
        materialized = self._materialize_checked(aligned, target, streaming=False)
        self._update(
            materialized,
            target,
            spec=spec,
            existing_schema=existing,
        )

    def _do_historify(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        spec: HistorifySpec,
        params_instance: Any,
    ) -> HistorifyRepairReport | None:
        """SCD Type 2 historify policy: read existing, validate, transform, write.

        Reads existing target data, validates creation rights when absent, runs
        :func:`~loom.etl.engines._historify.scd2_transform` with the engine's
        :meth:`_historify_ops`, aligns the rebuilt history to the physical schema of the
        table, or to its model's schema, then writes it. The existing frame is dropped
        before the write, so eager backends release the table snapshot instead of
        holding it alongside the rebuilt history.

        Args:
            frame:           Incoming input frame.
            target:          Resolved Delta target.
            spec:            Compiled historify spec.
            params_instance: Runtime params; forwarded to the engine for
                             ``effective_date`` resolution.

        Returns:
            A :class:`~loom.etl.HistorifyRepairReport` when a re-weave was
            performed, or ``None`` for a normal forward-only run.

        Raises:
            HistorifyDeleteMarkerError:     ``delete_marker`` missing or not boolean.
            HistorifyKeyConflictError:      Duplicate entity state vectors.
            HistorifyDateCollisionError:    Same-date ties in LOG mode.
            HistorifyTemporalConflictError: Future-open records detected.
        """
        physical = self._physical_schema(target) if spec.model_table is None else None
        existing = self._read_existing_data(target, frame, spec)
        create = existing is None
        if create:
            _ensure_can_create_missing_table(
                target=target,
                schema_mode=spec.schema_mode,
                missing_table_policy=self._missing_table_policy,
            )
        materialized = self._materialize_checked(frame, target, streaming=False)
        result, report = scd2_transform(
            self._historify_ops(), materialized, existing, spec, params_instance
        )
        del existing
        result = self._align(result, physical, spec)
        if report is not None:
            _log.warning(
                EtlEvent.HISTORIFY_RERUN_REQUIRED,
                extra={
                    EtlKey.TABLE: target.logical_ref.ref,
                    EtlKey.RERUN_DATES: [str(d) for d in report.dates_requiring_rerun],
                },
            )
        self._write_history(result, target, spec=spec, create=create)
        return report

    def _write_history(
        self,
        result: WriteFrameT,
        target: ResolvedTarget,
        *,
        spec: HistorifySpec,
        create: bool,
    ) -> None:
        """Write rebuilt history: create the table, or replace its scoped content."""
        if create:
            self._create(
                result,
                target,
                schema_mode=spec.schema_mode,
                partitions=spec.partition_scope or (),
            )
        elif spec.partition_scope:
            self._replace_rows_of(
                result,
                target,
                spec.partition_scope,
                mode=spec.method,
                schema_mode=spec.schema_mode,
            )
        else:
            self._replace(result, target, schema_mode=spec.schema_mode)

    def _apply_audit_columns(
        self,
        frame: InputFrameT,
        write_ctx: WriteContext | None,
        params_instance: Any,
        audit: AuditConfig,
    ) -> InputFrameT:
        """Inject audit columns into *frame* before the write.

        The default implementation is a no-op so that non-Polars backends
        (Spark) are not broken.  Override in backend subclasses to apply
        engine-specific column injection.

        Args:
            frame:           Input frame before write.
            write_ctx:       Step execution context carrying run identifiers.
            params_instance: Concrete params; used to resolve ``from_param``.
            audit:           Audit config from the storage configuration.

        Returns:
            Frame with audit columns added (or the original frame unchanged).
        """
        return frame

    @abstractmethod
    def _physical_schema(self, target: ResolvedTarget) -> PhysicalSchemaT | None:
        """Read physical schema for target, or None if not exists."""

    @abstractmethod
    def _read_existing_data(
        self,
        target: ResolvedTarget,
        frame: InputFrameT,
        spec: HistorifySpec,
    ) -> WriteFrameT | None:
        """Read existing target data for SCD Type 2, pruned to relevant partitions.

        Called before the incoming frame is fully materialized so that backends
        can extract partition-column values cheaply (e.g. from a LazyFrame) and
        use them to push down a partition filter — reading only the files that
        could be affected by the incoming delta, not the entire history table.

        When ``spec.partition_scope`` is set the implementation SHOULD restrict
        the read to the partitions present in ``frame``.  When it is ``None``
        the full table must be returned.

        Args:
            target: Resolved Delta target.
            frame:  Incoming input frame, not yet fully materialized.  Use it
                    only to extract distinct partition-column values.
            spec:   Compiled historify spec; ``spec.partition_scope`` carries
                    the partition column names.

        Returns:
            Backend frame with the (optionally pruned) current state, or
            ``None`` when the target table does not yet exist.
        """

    def _align(self, frame: FrameT, existing: PhysicalSchemaT | None, spec: TableSpec) -> FrameT:
        """Align *frame* with the schema the write targets, leaving it as is when there is none.

        A spec with a model aligns to the model's lake schema plus the audit columns the
        frame carries; any other spec aligns to the *existing* table's schema.
        """
        model_table = spec.model_table
        if model_table is None:
            schema = existing
        else:
            stamped = tuple(
                column
                for column in self._stamped_columns(frame)
                if column.name not in model_table.column_types
            )
            schema = self._physical_of(StructType.of_columns((*model_table.schema, *stamped)))
        if schema is None:
            return frame
        return cast(FrameT, schema.align(frame, spec.schema_mode))

    @abstractmethod
    def _physical_of(self, schema: StructType) -> PhysicalSchemaT:
        """Translate the lake *schema* to the engine's physical schema."""

    def _stamped_columns(self, frame: Any) -> tuple[ColumnSchema, ...]:
        """The columns :meth:`_apply_audit_columns` stamped on *frame*, with their types.

        None by default, as no audit column is stamped.
        """
        return ()

    def _log_model_schema(self, spec: TableSpec) -> None:
        """Log the columns of the model a table write applies, once per write."""
        model_table = spec.model_table
        if model_table is None:
            return
        _log.info(
            EtlEvent.MODEL_SCHEMA_APPLIED,
            extra={
                EtlKey.MODEL: model_table.model.__name__,
                EtlKey.TABLE: model_table.name,
                EtlKey.COLUMNS: list(model_table.column_names),
            },
        )

    def _merge_plan(
        self,
        frame: WriteFrameT,
        spec: MergeSpec,
        target: ResolvedTarget,
        columns: tuple[str, ...],
    ) -> MergePlan:
        """The MERGE of *spec* for the source *frame* of *columns*.

        Without partitions it warns that the MERGE cannot prune and reads no
        partition from *frame*; otherwise it prefilters on the partition
        combinations *frame* holds and logs how many it found.
        """
        table_ref = target.logical_ref.ref
        if not spec.partitions:
            _log.warning(EtlEvent.MERGE_PARTITIONS_UNDECLARED, extra={EtlKey.TABLE: table_ref})
            return MergePlan.from_spec(spec, [], columns)
        combos = self._distinct_rows(frame, spec.partitions)
        _log.debug(
            EtlEvent.MERGE_PARTITIONS_FOUND,
            extra={EtlKey.TABLE: table_ref, EtlKey.PARTITIONS: len(combos)},
        )
        return MergePlan.from_spec(spec, combos, columns)

    def _partition_filter(
        self, combos: list[dict[str, Any]], partitions: tuple[str, ...]
    ) -> Any | None:
        """The engine filter matching exactly the partition *combos*, nulls included.

        ``None`` when there is no combination or no partition column to match.
        """
        if not combos or not partitions:
            return None
        matches = (
            reduce(
                operator.and_,
                (self._equals_null_safe(column, combo[column]) for column in partitions),
            )
            for combo in combos
        )
        return reduce(operator.or_, matches)

    def _resolve_file_spec(self, spec: FileSpec, params_instance: Any) -> FileSpec:
        """Return a FileSpec with a physical URI, resolving alias and template."""
        return FileSpec(
            path=resolve_file_uri(
                spec.path,
                is_alias=spec.is_alias,
                locator=self._file_locator,
                params_instance=params_instance,
                role="IntoFile.from_alias",
            ),
            format=spec.format,
            is_alias=False,
            write_options=spec.write_options,
        )

    @abstractmethod
    def _distinct_rows(self, frame: WriteFrameT, columns: tuple[str, ...]) -> list[dict[str, Any]]:
        """The distinct rows of *columns* in *frame*."""

    @abstractmethod
    def _equals_null_safe(self, column: str, value: Any) -> Any:
        """The engine expression testing *column* equal to *value*, null equal to null."""

    @abstractmethod
    def _lineage_frame(
        self, rows: list[dict[str, Any]], columns: tuple[ColumnSchema, ...]
    ) -> InputFrameT:
        """Build the engine frame of lineage *rows* typed by *columns*."""

    def _row_count_if_cheap(self, frame: WriteFrameT) -> int | None:
        """Rows in *frame*, or ``None`` when the backend cannot tell without a scan."""
        _ = frame
        return None

    @abstractmethod
    def _pin_rows(self, frame: WriteFrameT) -> tuple[WriteFrameT, bool]:
        """Return *frame* computed once, and whether it has no rows.

        The write uses the returned frame, so it writes the rows that were
        counted.

        Raises:
            InvalidValue: When the backend cannot count the rows of *frame*
                before the write, such as a Spark streaming DataFrame.
        """

    def _release_pinned(self, frame: WriteFrameT) -> None:
        """Free what :meth:`_pin_rows` kept for *frame*, once nothing reads it.

        Called after the write, whether it succeeded or failed, and before
        :class:`EmptyReplaceError` is raised. An override must not raise, so
        the outcome of the write is the one the caller sees. Holds nothing by
        default.
        """
        _ = frame

    def _materialize_checked(
        self,
        frame: InputFrameT,
        target: ResolvedTarget,
        streaming: bool,
        *,
        allow_empty: bool = True,
    ) -> WriteFrameT:
        """Materialise *frame*, warning when the write carries no rows.

        When *allow_empty* is ``False`` the returned frame is the one whose
        rows were counted.

        Raises:
            EmptyReplaceError: When *allow_empty* is ``False`` and the
                materialised frame has no rows.
            InvalidValue: When *allow_empty* is ``False`` and the backend
                cannot count the rows of the materialised frame.
        """
        materialized = self._materialize_for_write(frame, streaming)
        if allow_empty:
            if self._row_count_if_cheap(materialized) == 0:
                _log.warning(
                    EtlEvent.WRITE_PRODUCED_NO_ROWS, extra={EtlKey.TABLE: target.logical_ref.ref}
                )
            return materialized
        pinned, empty = self._pin_rows(materialized)
        if empty:
            self._release_pinned(pinned)
            raise EmptyReplaceError(target.logical_ref.ref)
        return pinned

    @abstractmethod
    def _materialize_for_write(self, frame: InputFrameT, streaming: bool) -> WriteFrameT:
        """Convert input frame into write-ready frame for backend sinks."""

    @abstractmethod
    def _create(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Create new table."""

    @abstractmethod
    def _append(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
    ) -> None:
        """Append to existing table."""

    @abstractmethod
    def _replace(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
    ) -> None:
        """Replace existing table."""

    @abstractmethod
    def _replace_by(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        columns: tuple[str, ...],
        predicate: str,
        mode: str,
        schema_mode: SchemaMode,
    ) -> None:
        """Replace the rows of *columns* that *predicate* matches with *frame*, logged as *mode*."""

    @abstractmethod
    def _replace_where(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        predicate: str,
        mode: str,
        schema_mode: SchemaMode,
    ) -> None:
        """Replace the rows *predicate* matches with *frame*, logged as *mode*."""

    @abstractmethod
    def _upsert(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        spec: UpsertSpec,
        existing_schema: PhysicalSchemaT,
    ) -> None:
        """Upsert/merge into existing table."""

    @abstractmethod
    def _update(
        self,
        frame: WriteFrameT,
        target: ResolvedTarget,
        *,
        spec: UpdateSpec,
        existing_schema: PhysicalSchemaT,
    ) -> None:
        """Matched-only merge into existing table — never inserts."""

    @abstractmethod
    def _historify_ops(self) -> HistorifyOps[WriteFrameT]:
        """Return the SCD2 primitives of this engine."""

    @abstractmethod
    def _write_file(
        self,
        frame: InputFrameT,
        spec: FileSpec,
        params_instance: Any,
        /,
        *,
        streaming: bool,
    ) -> None:
        """Write to file (CSV, JSON, Parquet), resolving path templates from params."""


__all__ = ["_WritePolicy"]
