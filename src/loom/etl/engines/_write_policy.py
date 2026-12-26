"""Shared write policy via Template Method pattern.

This module provides the base class for all backend-specific target writers.
It implements the common "check-exists → create OR align+write" policy,
while delegating backend-specific operations to abstract hooks.
"""

from __future__ import annotations

import logging
import operator
from abc import abstractmethod
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from functools import reduce
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Protocol, Self, TypeVar, cast

from loom.core.errors import InternalError, InvalidType, InvalidValue
from loom.core.schema import SchemaMode
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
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
    TableSpec,
    TargetSpec,
    TempFanInSpec,
    TempSpec,
    UnsupportedUpsertDeleteFlagError,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._history import HistorifyRepairReport, HistorifySpec
from loom.etl.declarative.target._table import TableTargetSpec
from loom.etl.engines._historify import HISTORY_TRANSFORMS, HistorifyOps
from loom.etl.engines._merge import MergePlan
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.lineage._records import LineageRecord
from loom.etl.ports import TargetWriter
from loom.etl.schema._schema import ColumnSchema, SchemaNotFoundError, StructType
from loom.etl.storage._config import AuditConfig, MissingTablePolicy
from loom.etl.storage._file_locator import FileLocator, FileRoutes
from loom.etl.storage._locator import StorageLocator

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

    def carried_by(self, frame: Any) -> Self:
        """This schema with only the columns *frame* has."""
        ...


class PhysicalTable(Protocol):
    """The physical unit of one table for one write: where it lives and what storage holds.

    The table is opened once, the first time any of its facts is asked for;
    every fact is read from that handle when it is asked for, so after
    :meth:`refresh` it describes the refreshed commit. The object describes one write: an absent
    table stays absent for it even after the write creates the table.
    """

    @property
    def ref(self) -> TableRef:
        """The logical table the write targets."""
        ...

    def exists(self) -> bool:
        """Whether storage held the table when it was opened."""
        ...

    def schema(self) -> PhysicalSchema:
        """The schema of the stored table at the commit the handle holds."""
        ...

    def partition_columns(self) -> tuple[str, ...]:
        """The columns the stored table is physically partitioned by, in order."""
        ...

    def refresh(self) -> None:
        """Bring the table to its latest commit; an absent table stays absent."""
        ...

    def scan(self) -> object:
        """The stored rows as the engine's frame, not computed until asked."""
        ...


PhysicalTableT = TypeVar("PhysicalTableT", bound=PhysicalTable)


@dataclass(frozen=True, slots=True)
class _PreparedWrite(Generic[FrameT, PhysicalTableT]):
    """The rows a write sends to an existing table, and that table.

    The table was refreshed once after the step plan ran, and the write
    commits on that snapshot.

    Attributes:
        frame:       The rows written, aligned to the table's schema.
        table:       The existing table written.
        schema_mode: Schema evolution strategy of the write.
    """

    frame: FrameT
    table: PhysicalTableT
    schema_mode: SchemaMode

    def with_frame(self, frame: FrameT) -> Self:
        """This write with *frame* in place of its rows, on the same table snapshot."""
        return replace(self, frame=frame)


class _WritePolicy(TargetWriter, Generic[InputFrameT, WriteFrameT, PhysicalTableT]):
    """Base class for backend-specific target writers using Template Method pattern.

    Implements the shared write policy:
    1. Check if target exists
    2. If not exists → validate can create → create
    3. If exists → align schema → materialize → write

    Backend subclasses implement the hooks (_physical_table, _append, etc.).
    """

    _dialect: ClassVar[type[SqlPredicateDialect]]

    def __init__(
        self,
        *,
        locator: StorageLocator,
        missing_table_policy: MissingTablePolicy,
        audit_config: AuditConfig | None = None,
        file_locator: FileLocator | None = None,
    ) -> None:
        self._locator = locator
        self._missing_table_policy = missing_table_policy
        self._audit_config: AuditConfig = audit_config or AuditConfig()
        self._files = FileRoutes(file_locator)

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
        return self._lineage_frame(rows, record_type.schema)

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
                "TEMP writes are handled by TempStore in ETLExecutor."
            )
        if isinstance(spec, ClientSpec):
            raise InternalError(
                f"{type(self).__name__} does not support client targets. "
                "ClientStep execution is handled by ETLExecutor before write() is called. "
                "This is an internal error — ClientSpec should never reach write()."
            )

        frame = self._apply_audit_columns(frame, write_ctx, params_instance, self._audit_config)
        table = self._physical_table(spec.table_ref)
        self._log_model_schema(spec)
        if isinstance(spec, TableTargetSpec):
            self._check_partitions(table, spec)
        self._dispatch_table_write(frame, table, spec, params_instance, streaming)

    def _dispatch_table_write(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: TargetSpec,
        params_instance: Any,
        streaming: bool,
    ) -> None:
        """Route a table write to the policy method of the spec's write mode."""
        match spec:
            case AppendSpec():
                self._do_append(frame, table, spec, streaming)
            case ReplaceSpec():
                self._do_replace(frame, table, spec, streaming)
            case ReplaceBySpec():
                self._do_replace_by(frame, table, spec, streaming)
            case ReplacePartitionValuesSpec():
                self._do_replace_partition_values(frame, table, spec, params_instance, streaming)
            case ReplaceWhereSpec():
                self._do_replace_where(frame, table, spec, params_instance, streaming)
            case UpsertSpec():
                self._do_upsert(frame, table, spec, streaming)
            case UpdateSpec():
                self._do_update(frame, table, spec, streaming)
            case HistorifySpec():
                self._do_historify(frame, table, spec, params_instance)
            case _:
                raise InternalError(f"Unsupported target spec: {type(spec)!r}")

    @contextmanager
    def _prepared_write(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        *,
        spec: TableSpec,
        streaming: bool,
        allow_empty: bool = True,
    ) -> Generator[_PreparedWrite[WriteFrameT, PhysicalTableT] | None]:
        """Run the shared policy up to the point where the write mode differs.

        The policy is the same for every mode that may create its destination:
        when the table is absent, check that creating it is allowed and create
        it from *frame*; when it is present, align *frame* to it, materialise
        the result and bring the table to its latest commit. A spec with a
        model aligns and creates to the model's schema instead of the physical
        one. Rows pinned for ``allow_empty=False`` are released when the block
        exits, whether the write succeeded or failed.

        Args:
            frame:       Input frame for the write.
            table:       The destination table.
            spec:        Table spec of the write; carries the schema mode, the
                         optional model and the partitions of a created table.
            streaming:   Hint for lazy backends to stream the materialisation.
            allow_empty: When ``False``, raise :class:`EmptyReplaceError` for a
                         frame with no rows, before the table is created or
                         written.

        Yields:
            The prepared write when the table already exists and the block
            must still issue its mode-specific write, or ``None`` when the
            table was absent and has just been created from *frame*.
        """
        exists = table.exists()
        if not exists:
            self._ensure_can_create(table, spec)
        aligned = self._align(frame, table, spec)
        with self._rows_for_write(
            aligned, table.ref, streaming=streaming, allow_empty=allow_empty
        ) as rows:
            if exists:
                yield self._prepared_at_latest_commit(table, rows, spec.schema_mode)
                return
            self._create(rows, table, partitions=spec.created_partitions)
            yield None

    @contextmanager
    def _rows_for_write(
        self, frame: InputFrameT, ref: TableRef, *, streaming: bool, allow_empty: bool
    ) -> Generator[WriteFrameT]:
        """The materialised rows of *frame*, kept for the block when *allow_empty* is ``False``.

        Rows kept by :meth:`_pin_rows` are released when the block exits.

        Raises:
            EmptyReplaceError: *allow_empty* is ``False`` and *frame* has no rows.
        """
        if allow_empty:
            yield self._materialize_checked(frame, ref, streaming)
            return
        pinned, empty = self._pin_rows(self._materialize_for_write(frame, streaming))
        try:
            if empty:
                raise EmptyReplaceError(ref.ref)
            yield pinned
        finally:
            self._release_pinned(pinned)

    def _prepared_at_latest_commit(
        self, table: PhysicalTableT, frame: FrameT, schema_mode: SchemaMode
    ) -> _PreparedWrite[FrameT, PhysicalTableT]:
        """Bring *table* to its latest commit, then pair it with the rows *frame* writes to it.

        Called once per write, after the step plan ran, so a write that
        follows a long step commits against the table as it is now.
        """
        table.refresh()
        return _PreparedWrite(frame=frame, table=table, schema_mode=schema_mode)

    def _ensure_can_create(self, table: PhysicalTableT, spec: TableSpec) -> None:
        """Refuse to create the absent *table* unless the schema mode or the policy allow it.

        Raises:
            SchemaNotFoundError: Neither ``spec.schema_mode`` nor the missing-table
                policy allows creating the table.
        """
        ref = table.ref
        schema_mode = spec.schema_mode
        if self._missing_table_policy is MissingTablePolicy.ERROR:
            advice = (
                "storage.missing_table_policy='error' never creates it: "
                "set storage.missing_table_policy='create' "
                "(or 'schema_mode' with SchemaMode.OVERWRITE), or create the table first."
            )
        elif (
            self._missing_table_policy is MissingTablePolicy.CREATE
            or schema_mode is SchemaMode.OVERWRITE
        ):
            return
        else:
            advice = "Use SchemaMode.OVERWRITE or set storage.missing_table_policy='create'."
        raise SchemaNotFoundError(f"Destination table does not yet exist: {ref.ref}. {advice}")

    def _create_missing(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        *,
        spec: TableSpec,
        streaming: bool,
    ) -> None:
        """Create the absent destination *table* from *frame*.

        A spec with a model creates the table with the model's types.

        Raises:
            SchemaNotFoundError: The schema mode and the missing-table policy
                do not allow creating the table.
        """
        self._ensure_can_create(table, spec)
        aligned = self._align(frame, table, spec)
        self._create(
            self._materialize_checked(aligned, table.ref, streaming),
            table,
            partitions=spec.created_partitions,
        )

    def _do_append(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: AppendSpec,
        streaming: bool,
    ) -> None:
        """Append policy: check exists → create OR align → write."""
        with self._prepared_write(frame, table, spec=spec, streaming=streaming) as prepared:
            if prepared is not None:
                self._append(prepared)

    def _do_replace(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: ReplaceSpec,
        streaming: bool,
    ) -> None:
        """Replace policy: check exists → create OR align → write."""
        with self._prepared_write(
            frame, table, spec=spec, streaming=streaming, allow_empty=spec.allow_empty
        ) as prepared:
            if prepared is not None:
                self._replace(prepared)

    def _do_replace_by(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: ReplaceBySpec,
        streaming: bool,
    ) -> None:
        """Replace-by policy: check exists → create OR align → write."""
        with self._prepared_write(frame, table, spec=spec, streaming=streaming) as prepared:
            if prepared is not None:
                self._replace_rows_of(prepared, spec.columns, mode=spec.method)

    def _do_replace_partition_values(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: ReplacePartitionValuesSpec,
        params_instance: Any,
        streaming: bool,
    ) -> None:
        """Partition-value policy: resolve the row → check exists → create OR align → write."""
        row = spec.partition_row(params_instance)
        predicate = self._dialect.matching_rows([row], tuple(row))
        self._replace_matching(frame, table, spec, predicate, streaming)

    def _replace_rows_of(
        self,
        prepared: _PreparedWrite[WriteFrameT, PhysicalTableT],
        columns: tuple[str, ...],
        *,
        mode: str,
    ) -> None:
        """Replace the rows whose values of *columns* appear in the frame, nulls included."""
        rows = self._distinct_rows(prepared.frame, columns)
        self._replace_rows(prepared, rows, columns, mode=mode)

    def _replace_rows(
        self,
        prepared: _PreparedWrite[WriteFrameT, PhysicalTableT],
        rows: list[dict[str, Any]],
        columns: tuple[str, ...],
        *,
        mode: str,
    ) -> None:
        """Replace the stored rows matching the *columns* of *rows* with the prepared frame."""
        predicate = self._rows_predicate(rows, columns, prepared.table.ref)
        if predicate is not None:
            self._replace_where(
                prepared.with_frame(self._order_for_replace(prepared.frame, columns)),
                predicate=predicate,
                mode=mode,
            )

    def _order_for_replace(self, frame: WriteFrameT, columns: tuple[str, ...]) -> WriteFrameT:
        """*frame* laid out for replacing the rows of *columns*; as it is unless an engine sorts."""
        return frame

    def _rows_predicate(
        self, rows: list[dict[str, Any]], columns: tuple[str, ...], ref: TableRef
    ) -> str | None:
        """The predicate replacing the distinct *rows* of *columns*, ``None`` when there are none.

        A write with no rows replaces nothing, which is logged.
        """
        if not rows:
            _log.warning(ETLEvent.REPLACE_PARTITIONS_EMPTY, extra={ETLKey.TABLE: ref.ref})
            return None
        return self._dialect.matching_rows(rows, columns)

    def _check_partitions(self, table: PhysicalTableT, spec: TableTargetSpec) -> None:
        """Refuse a write the partitions of the stored *table* do not serve.

        The stored partition columns are read once, and only when the model of *spec*
        declares partitions or the write requires them.

        Raises:
            InvalidValue: The table is partitioned by other columns than the model
                declares, or lacks one the write requires.
        """
        declared, required = spec.model_partitions, spec.physical_partitions
        if not (declared or required) or not table.exists():
            return
        stored = table.partition_columns()
        if declared and set(stored) != set(declared):
            raise InvalidValue(
                f"{table.ref.ref}: the table is partitioned by {list(stored) or 'nothing'} "
                f"but its model declares __partition_by__ {list(declared)}. Recreate the "
                "table with those partitions, or change __partition_by__."
            )
        missing = [col for col in required if col not in stored]
        if missing:
            raise InvalidValue(
                "replace_partitions: the target table is partitioned by "
                f"{list(stored) or 'nothing'} but the write asked for {list(required)} "
                f"(missing: {missing}). For value-based replacement on these columns "
                f"use replace_by instead."
            )

    def _do_replace_where(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: ReplaceWhereSpec,
        params_instance: Any,
        streaming: bool,
    ) -> None:
        """Replace where policy: compile predicate → check exists → create OR align → write."""
        predicate = self._dialect(params_instance).render(spec.replace_predicate)
        self._replace_matching(frame, table, spec, predicate, streaming)

    def _replace_matching(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: ReplacePartitionValuesSpec | ReplaceWhereSpec,
        predicate: str,
        streaming: bool,
    ) -> None:
        """Replace the rows *predicate* matches with the rows of *frame*."""
        with self._prepared_write(frame, table, spec=spec, streaming=streaming) as prepared:
            if prepared is not None:
                self._replace_where(prepared, predicate=predicate, mode=spec.method)

    def _do_upsert(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: UpsertSpec,
        streaming: bool,
    ) -> None:
        """Upsert policy: check exists → create OR align+write.

        A spec with ``delete_flag`` set is handled by :meth:`_upsert_deleting`.
        The default implementation refuses that spec.
        """
        if spec.delete_flag is not None:
            self._upsert_deleting(frame, table, spec, spec.delete_flag)
            return
        with self._prepared_write(frame, table, spec=spec, streaming=False) as prepared:
            if prepared is not None:
                self._merge(prepared, spec)

    def _upsert_deleting(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: UpsertSpec,
        flag: str,
    ) -> None:
        """Delete matched rows whose *flag* column is true, and upsert the rest.

        Raises:
            UnsupportedUpsertDeleteFlagError: This writer does not implement
                ``delete_flag``.
        """
        _ = (frame, table, spec)
        raise UnsupportedUpsertDeleteFlagError(type(self).__name__, flag)

    def _do_update(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: UpdateSpec,
        streaming: bool,
    ) -> None:
        """Update policy: require exists → align → merge, never creating the table.

        Raises:
            SchemaNotFoundError: The table does not exist.
        """
        if not table.exists():
            raise SchemaNotFoundError(
                f"Destination table does not exist: {table.ref.ref}. "
                "update() never inserts, so it cannot create the table — "
                "create it first with append/replace/upsert."
            )
        with self._prepared_write(frame, table, spec=spec, streaming=False) as prepared:
            if prepared is not None:
                self._merge(prepared, spec)

    def _do_historify(
        self,
        frame: InputFrameT,
        table: PhysicalTableT,
        spec: HistorifySpec,
        params_instance: Any,
    ) -> HistorifyRepairReport | None:
        """Rebuild the SCD Type 2 history of *table* with *frame* and write it.

        *frame* is materialised once through :meth:`_materialize_for_write`,
        and never when a missing table may not be created. An existing table
        is refreshed once, before its history is read. An engine whose handle
        holds a snapshot, as Polars does, writes the rebuilt history on that
        same snapshot; on Spark the read and the write are separate
        transactions, each at the latest commit. The existing history is
        released before the write.

        Args:
            params_instance: Runtime params; forwarded to the engine for
                             ``effective_date`` resolution.

        Returns:
            A :class:`~loom.etl.declarative.target.HistorifyRepairReport` when a re-weave was
            performed, or ``None`` for a normal forward-only run.

        Raises:
            SchemaNotFoundError:            The table is missing and may not be created.
            HistorifyDeleteMarkerError:     ``delete_marker`` missing or not boolean.
            HistorifyKeyConflictError:      Duplicate entity state vectors.
            HistorifyDateCollisionError:    Same-date ties in LOG mode.
            HistorifyTemporalConflictError: Future-open records detected.
            InvalidValue:                   A ``partition_scope`` column holds a date and time.
        """
        if not table.exists():
            self._ensure_can_create(table, spec)
        materialized = self._materialize_checked(frame, table.ref, streaming=False)
        self._check_partition_scope(materialized, spec)
        table.refresh()
        existing = None
        if table.exists():
            if spec.partition_scope:
                self._check_partition_scope(table.scan(), spec)
            existing = self._read_existing_data(table, materialized, spec)
        result, report = self._rebuild_history(materialized, existing, spec, params_instance)
        read_partitions = (
            self._distinct_rows(existing, spec.partition_scope)
            if existing is not None and spec.partition_scope
            else []
        )
        del existing
        if report is not None:
            _log.warning(
                ETLEvent.HISTORIFY_RERUN_REQUIRED,
                extra={
                    ETLKey.TABLE: table.ref.ref,
                    ETLKey.RERUN_DATES: [str(d) for d in report.dates_requiring_rerun],
                },
            )
        aligned = self._align(result, table, spec)
        self._check_partition_scope(aligned, spec)
        self._write_history(aligned, table, spec, read_partitions)
        return report

    def _check_partition_scope(self, frame: object, spec: HistorifySpec) -> None:
        """Refuse a ``partition_scope`` column that *frame* types as date and time.

        Raises:
            InvalidValue: Such a column exists.
        """
        if not spec.partition_scope:
            return
        columns = self._historify_ops().datetime_columns(frame, spec.partition_scope)
        if columns:
            raise InvalidValue(
                f"IntoHistory: 'partition_scope' columns {columns} hold a date and time. "
                "Partition by a date column instead, or remove them from 'partition_scope'."
            )

    def _rebuild_history(
        self,
        frame: WriteFrameT,
        existing: WriteFrameT | None,
        spec: HistorifySpec,
        params_instance: Any,
    ) -> tuple[WriteFrameT, HistorifyRepairReport | None]:
        """Merge *frame* into the *existing* history with the engine's frame operations."""
        history = HISTORY_TRANSFORMS[spec.mode].from_spec(
            self._historify_ops(), spec, params_instance
        )
        return history.apply(frame, existing)

    def _write_history(
        self,
        result: WriteFrameT,
        table: PhysicalTableT,
        spec: HistorifySpec,
        read_partitions: list[dict[str, Any]],
    ) -> None:
        """Write rebuilt history: create the absent table, or replace the existing content.

        With ``partition_scope``, an existing table has the partitions of *result* and
        *read_partitions* replaced.

        Args:
            read_partitions: Distinct ``partition_scope`` values of the history
                             read, in the table's types.
        """
        if not table.exists():
            self._create(result, table, partitions=spec.created_partitions)
            return
        prepared = _PreparedWrite(frame=result, table=table, schema_mode=spec.schema_mode)
        scope = spec.partition_scope
        if not scope:
            self._replace(prepared)
            return
        touched = {
            tuple(row[column] for column in scope): row
            for row in (*self._distinct_rows(result, scope), *read_partitions)
        }
        self._replace_rows(prepared, list(touched.values()), scope, mode=spec.method)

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
    def _physical_table(self, ref: TableRef) -> PhysicalTableT:
        """The physical table of *ref*, located through the locator, for one write.

        Nothing is read until asked.
        """

    @abstractmethod
    def _read_existing_data(
        self,
        table: PhysicalTableT,
        frame: WriteFrameT,
        spec: HistorifySpec,
    ) -> WriteFrameT:
        """Read the stored *table*'s history, pruned to the partitions *frame* touches.

        Called only for a table that exists; a table that vanished since it was
        opened raises the engine's error, never reads as a first run. When
        ``spec.partition_scope`` is set the implementation SHOULD restrict the
        read to the partitions present in *frame*, pushing them down as a
        filter so only the files the batch could affect are read.  When it is
        ``None`` the full table must be returned.

        Args:
            frame:  The materialised incoming batch; read only for its
                    distinct partition-column values.
        """

    def _align(self, frame: FrameT, table: PhysicalTableT, spec: TableSpec) -> FrameT:
        """Align *frame* with the schema the write targets, leaving it as is when there is none."""
        schema = self._target_schema(frame, table, spec)
        if schema is None:
            return frame
        return cast(FrameT, schema.align(frame, spec.schema_mode))

    def _target_schema(
        self, frame: object, table: PhysicalTableT, spec: TableSpec
    ) -> PhysicalSchema | None:
        """The schema a write of *frame* targets, ``None`` when there is none.

        A MERGE into a stored table targets only the columns *frame* carries, so the
        others keep their stored values.
        """
        schema = self._table_schema(frame, table, spec)
        if schema is not None and isinstance(spec, MergeSpec) and table.exists():
            return schema.carried_by(frame)
        return schema

    def _table_schema(
        self, frame: object, table: PhysicalTableT, spec: TableSpec
    ) -> PhysicalSchema | None:
        """Every column of the table *spec* writes, ``None`` when nothing declares them.

        A spec with a model targets the model's lake schema plus the audit columns *frame*
        carries, without reading the stored table; any other spec targets the stored
        *table*'s schema, and an absent table has none.
        """
        model_table = spec.model_table
        if model_table is not None:
            stamped = tuple(
                column
                for column in self._stamped_columns(frame)
                if column.name not in model_table.column_types
            )
            return self._physical_of(StructType.of_columns((*model_table.schema, *stamped)))
        if not table.exists():
            return None
        return table.schema()

    @abstractmethod
    def _physical_of(self, schema: StructType) -> PhysicalSchema:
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
            ETLEvent.MODEL_SCHEMA_APPLIED,
            extra={
                ETLKey.MODEL: model_table.model.__name__,
                ETLKey.TABLE: model_table.name,
                ETLKey.COLUMNS: list(model_table.column_names),
            },
        )

    def _merge_plan(
        self,
        frame: WriteFrameT,
        spec: MergeSpec,
        ref: TableRef,
        columns: tuple[str, ...],
    ) -> MergePlan:
        """The MERGE of *spec* for the source *frame* of *columns*.

        Without partitions it warns that the MERGE cannot prune and reads no
        partition from *frame*; otherwise it prefilters on the partition
        combinations *frame* holds and logs how many it found.
        """
        table_ref = ref.ref
        if not spec.partitions:
            _log.warning(ETLEvent.MERGE_PARTITIONS_UNDECLARED, extra={ETLKey.TABLE: table_ref})
            return MergePlan.from_spec(spec, [], columns, self._dialect)
        combos = self._distinct_rows(frame, spec.partitions)
        _log.debug(
            ETLEvent.MERGE_PARTITIONS_FOUND,
            extra={ETLKey.TABLE: table_ref, ETLKey.PARTITIONS: len(combos)},
        )
        return MergePlan.from_spec(spec, combos, columns, self._dialect)

    def _partition_filter(
        self, combos: list[dict[str, Any]], partitions: tuple[str, ...]
    ) -> Any | None:
        """The engine filter matching exactly the partition *combos*, nulls included.

        ``None`` when there is no combination to match.
        """
        if not combos:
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
        return replace(spec, path=self._files.uri(spec, params_instance), is_alias=False)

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

        Called by :meth:`_rows_for_write` once its block exits, whether the
        write succeeded or failed, and before :class:`EmptyReplaceError` is
        raised. An override must not raise, so the outcome of the write is the
        one the caller sees. Holds nothing by default.
        """
        _ = frame

    def _materialize_checked(
        self, frame: InputFrameT, ref: TableRef, streaming: bool
    ) -> WriteFrameT:
        """Materialise *frame*, warning when the write to *ref* carries no rows."""
        materialized = self._materialize_for_write(frame, streaming)
        self._warn_when_empty(materialized, ref)
        return materialized

    def _warn_when_empty(self, frame: WriteFrameT, ref: TableRef) -> None:
        """Warn that the write to *ref* carries no rows, when *frame* tells cheaply."""
        if self._row_count_if_cheap(frame) == 0:
            _log.warning(ETLEvent.WRITE_PRODUCED_NO_ROWS, extra={ETLKey.TABLE: ref.ref})

    @abstractmethod
    def _materialize_for_write(self, frame: InputFrameT, streaming: bool) -> WriteFrameT:
        """Convert input frame into write-ready frame for backend sinks."""

    @abstractmethod
    def _create(
        self,
        frame: WriteFrameT,
        table: PhysicalTableT,
        *,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Create the absent *table* from *frame*, partitioned by *partitions*."""

    @abstractmethod
    def _append(self, prepared: _PreparedWrite[WriteFrameT, PhysicalTableT]) -> None:
        """Append the prepared frame to its stored table."""

    @abstractmethod
    def _replace(self, prepared: _PreparedWrite[WriteFrameT, PhysicalTableT]) -> None:
        """Replace the content of the stored table with the prepared frame."""

    @abstractmethod
    def _replace_where(
        self,
        prepared: _PreparedWrite[WriteFrameT, PhysicalTableT],
        *,
        predicate: str,
        mode: str,
    ) -> None:
        """Replace the stored rows *predicate* matches with the prepared frame, logged as *mode*."""

    @abstractmethod
    def _merge(
        self, prepared: _PreparedWrite[WriteFrameT, PhysicalTableT], spec: MergeSpec
    ) -> None:
        """Merge the prepared frame into its stored table as *spec* declares.

        Matched rows are updated; unmatched source rows are inserted only when
        ``spec.inserts_unmatched``.
        """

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
