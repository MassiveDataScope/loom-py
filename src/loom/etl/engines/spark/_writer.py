"""Spark target writer implementing _WritePolicy hooks."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from typing import Any, cast

from delta.tables import DeltaMergeBuilder, DeltaTable
from pyspark.errors.exceptions.base import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.column import Column
from pyspark.storagelevel import StorageLevel

from loom.core.errors import InvalidValue
from loom.etl.declarative._format import Format
from loom.etl.declarative._write_options import (
    CsvWriteOptions,
    JsonWriteOptions,
    ParquetWriteOptions,
)
from loom.etl.declarative.target import (
    AppendSpec,
    MergeSpec,
    SchemaMode,
    UnsupportedUpsertDeleteFlagError,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._history import HistorifySpec
from loom.etl.engines._format_registry import resolve_format_handler, write_options_or_default
from loom.etl.engines._merge import SOURCE_ALIAS, TARGET_ALIAS, MergePlan
from loom.etl.engines._write_policy import _WritePolicy
from loom.etl.engines.spark._dtype import frame_type_to_spark
from loom.etl.engines.spark._from_json import is_json_decode_failure
from loom.etl.engines.spark._historify import SparkHistorifyOps
from loom.etl.engines.spark._schema import SparkPhysicalSchema
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.schema._schema import ColumnSchema, StructType
from loom.etl.storage._config import MissingTablePolicy
from loom.etl.storage._file_locator import FileLocator
from loom.etl.storage._locator import TableLocator, _as_locator
from loom.etl.storage.routing import (
    CatalogRouteResolver,
    CatalogTarget,
    PathRouteResolver,
    ResolvedTarget,
    TableRouteResolver,
)

_log = logging.getLogger(__name__)


class SparkTargetWriter(_WritePolicy[DataFrame, DataFrame, SparkPhysicalSchema]):
    """Spark target writer using Delta Lake."""

    def __init__(
        self,
        spark: SparkSession,
        locator: str | TableLocator | None = None,
        *,
        route_resolver: TableRouteResolver | None = None,
        missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
        file_locator: FileLocator | None = None,
    ) -> None:
        self._spark = spark

        if route_resolver is None:
            if locator is None:
                resolver: TableRouteResolver = CatalogRouteResolver()
            else:
                resolver = PathRouteResolver(_as_locator(locator))
        else:
            resolver = route_resolver

        super().__init__(
            resolver=resolver,
            missing_table_policy=missing_table_policy,
            file_locator=file_locator,
        )

    def append(
        self,
        frame: DataFrame,
        table_ref: Any,
        params_instance: Any,
        *,
        streaming: bool = False,
    ) -> None:
        """Append frame to table, creating it on first write (``RecordFrameTargetWriter``)."""
        spec = AppendSpec(table_ref=table_ref, schema_mode=SchemaMode.EVOLVE)
        self.write(frame, spec, params_instance, streaming=streaming)

    def is_json_decode_failure(self, error: Exception) -> bool:
        """Whether *error* is the engine refusing a JSON document while decoding a column."""
        return is_json_decode_failure(error)

    def _lineage_frame(
        self, rows: list[dict[str, Any]], columns: tuple[ColumnSchema, ...]
    ) -> DataFrame:
        """The DataFrame of lineage *rows* typed by *columns*."""
        schema = T.StructType(
            [T.StructField(c.name, frame_type_to_spark(c.dtype), c.nullable) for c in columns]
        )
        return self._spark.createDataFrame(rows, schema=schema)

    def _distinct_rows(self, frame: DataFrame, columns: tuple[str, ...]) -> list[dict[str, Any]]:
        """The distinct rows of *columns* in *frame*."""
        return [row.asDict() for row in frame.select(*columns).distinct().collect()]

    def _equals_null_safe(self, column: str, value: Any) -> Column:
        """*column* equal to *value*, null equal to null."""
        return F.col(column).eqNullSafe(value)

    def _physical_schema(self, target: ResolvedTarget) -> SparkPhysicalSchema | None:
        """Read physical schema from Spark/Delta."""
        if isinstance(target, CatalogTarget):
            if not self._spark.catalog.tableExists(target.catalog_ref.ref):
                return None
            fields = self._spark.table(target.catalog_ref.ref).schema.fields
            return SparkPhysicalSchema(schema=T.StructType(list(fields)))

        try:
            dt = DeltaTable.forPath(self._spark, target.location.uri)
            return SparkPhysicalSchema(schema=dt.toDF().schema)
        except AnalysisException:
            return None

    def _physical_of(self, schema: StructType) -> SparkPhysicalSchema:
        """The Spark schema of the lake *schema*."""
        return SparkPhysicalSchema.of_model(schema)

    def _materialize_for_write(self, frame: DataFrame, streaming: bool) -> DataFrame:
        """Return Spark frame unchanged (already materialized/eager)."""
        _ = streaming
        return frame

    def _pin_rows(self, frame: DataFrame) -> tuple[DataFrame, bool]:
        """Return *frame* computed once and kept, and whether it has no rows.

        A classic DataFrame is computed with ``localCheckpoint(eager=True)``:
        the check and the write both read the rows kept on the executors, and
        losing an executor before the write ends fails the write instead of
        recomputing the frame. A DataFrame without ``localCheckpoint()``,
        such as a pyspark 3.5 Spark Connect DataFrame, is persisted with
        ``MEMORY_AND_DISK`` and counted; the write reads the cached rows, but
        Spark recomputes a cached block it loses, so that write may read rows
        other than the ones counted.

        Raises:
            InvalidValue: When *frame* is a streaming DataFrame, whose rows
                cannot be counted before the write.
        """
        if frame.isStreaming:
            raise InvalidValue(
                "replace(allow_empty=False) needs a batch DataFrame to check for rows, "
                "but the frame to write is a streaming DataFrame. Read the source as a "
                "batch DataFrame or declare replace() without allow_empty=False."
            )
        classic = isinstance(frame, DataFrame)
        if classic:
            pinned = frame.localCheckpoint(eager=True)
        else:
            pinned = frame.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            return pinned, bool(pinned.isEmpty()) if classic else int(pinned.count()) == 0
        except BaseException:
            self._release_pinned(pinned)
            raise

    def _release_pinned(self, frame: DataFrame) -> None:
        """Free the blocks :meth:`_pin_rows` kept for *frame*, best effort.

        A failure to free them is logged as a warning and never raised, so it
        cannot replace the outcome of the write: the written table, the write
        error or :class:`~loom.etl.EmptyReplaceError`.
        """
        try:
            if isinstance(frame, DataFrame):
                java_frame: Any = frame._jdf
                java_frame.queryExecution().logical().rdd().unpersist(False)
            else:
                frame.unpersist()
        except Exception:
            _log.warning(EtlEvent.PINNED_ROWS_RELEASE_FAILED, exc_info=True)

    def _create(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Create new Delta table."""
        writer = (
            frame.write.format("delta")
            .option("optimizeWrite", "true")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if partitions:
            writer = writer.partitionBy(*partitions)
        self._sink(writer, target)

    def _append(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
    ) -> None:
        """Append to existing Delta table."""
        writer = frame.write.format("delta").option("optimizeWrite", "true").mode("append")
        if schema_mode is SchemaMode.EVOLVE:
            writer = writer.option("mergeSchema", "true")
        self._sink(writer, target)

    def _replace(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        schema_mode: SchemaMode,
    ) -> None:
        """Overwrite existing Delta table."""
        self._overwrite(
            frame, target, mode="replace", overwrite_schema=schema_mode is SchemaMode.OVERWRITE
        )

    def _physical_partition_columns(
        self, target: ResolvedTarget, existing: SparkPhysicalSchema
    ) -> tuple[str, ...]:
        """The partition columns the Delta log of *target* records."""
        _ = existing
        detail = self._delta_table(target).detail().select("partitionColumns").first()
        return tuple(detail["partitionColumns"]) if detail is not None else ()

    def _order_for_replace(self, frame: DataFrame, columns: tuple[str, ...]) -> DataFrame:
        """*frame* sorted by *columns* within each task, so each writes few files per partition."""
        return frame.sortWithinPartitions(*columns)

    def _replace_where(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        predicate: str,
        mode: str,
        schema_mode: SchemaMode,
    ) -> None:
        """Overwrite the rows *predicate* matches with *frame*."""
        self._overwrite(frame, target, mode=mode, predicate=predicate)

    def _overwrite(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        mode: str,
        predicate: str | None = None,
        overwrite_schema: bool = False,
    ) -> None:
        """Overwrite *target* with *frame*, only the rows *predicate* matches when given.

        Args:
            frame:            The rows written.
            target:           The Delta table written.
            mode:             The write-mode name the write is logged under.
            predicate:        SQL predicate of the replaced rows; ``None`` replaces the table.
            overwrite_schema: Whether the table schema is replaced alongside the data.
        """
        _log.info(
            EtlEvent.DELTA_WRITE_STARTED,
            extra={EtlKey.MODE: mode, EtlKey.TABLE: target.logical_ref.ref},
        )
        writer = frame.write.format("delta").option("optimizeWrite", "true").mode("overwrite")
        if predicate is not None:
            writer = writer.option("replaceWhere", predicate)
        if overwrite_schema:
            writer = writer.option("overwriteSchema", "true")
        self._sink(writer, target)

    def _upsert(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        spec: UpsertSpec,
        existing_schema: SparkPhysicalSchema,
    ) -> None:
        """Merge frame into target using Delta MERGE (delta-spark)."""
        if spec.delete_flag is not None:
            raise UnsupportedUpsertDeleteFlagError(type(self).__name__, spec.delete_flag)
        _ = existing_schema
        merger, plan = self._matched_update_merger(frame, target, spec)
        merger.whenNotMatchedInsert(
            values=cast(dict[str, str | Column], plan.insert_values)
        ).execute()

    def _update(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        *,
        spec: UpdateSpec,
        existing_schema: SparkPhysicalSchema,
    ) -> None:
        """Merge frame into target using a matched-only Delta MERGE.

        No ``whenNotMatchedInsert`` clause is emitted, so unmatched source
        rows are ignored and the MERGE inserts zero rows by construction.
        """
        _ = existing_schema
        merger, _plan = self._matched_update_merger(frame, target, spec)
        merger.execute()

    def _matched_update_merger(
        self,
        frame: DataFrame,
        target: ResolvedTarget,
        spec: MergeSpec,
    ) -> tuple[DeltaMergeBuilder, MergePlan]:
        """Build the Delta MERGE up to the shared ``whenMatchedUpdate`` clause.

        Both :meth:`_upsert` and :meth:`_update` start from the same merge:
        partition-combo pre-filter, ON predicate, and the matched-update
        column map.  The caller chains its remaining clauses and executes.
        """
        dt = self._delta_table(target)
        merge_plan = self._merge_plan(frame, spec, target, tuple(frame.columns))

        merger = (
            dt.alias(TARGET_ALIAS)
            .merge(frame.alias(SOURCE_ALIAS), merge_plan.predicate)
            .whenMatchedUpdate(set=cast(dict[str, str | Column], merge_plan.update_set))
        )
        return merger, merge_plan

    def _read_existing_data(
        self,
        target: ResolvedTarget,
        frame: DataFrame,
        spec: HistorifySpec,
    ) -> DataFrame | None:
        """Read existing Delta data pruned to the partitions present in ``frame``.

        For ``CatalogTarget`` tables the catalog existence check is used as a
        guard.  For path targets an ``AnalysisException`` on load signals the
        table does not yet exist.

        When ``spec.partition_scope`` is set the returned DataFrame carries a
        filter on the partition columns.  Spark's Delta scan optimizer pushes
        column-level ``isin`` predicates to file-selection at execution time —
        only the matching Parquet partition directories are opened.

        Args:
            target: Resolved Delta target (catalog or path).
            frame:  Incoming Spark DataFrame; partition-column values are
                    collected with a small distinct action.
            spec:   Historify spec; ``partition_scope`` carries column names.

        Returns:
            DataFrame of existing rows (possibly filtered), or ``None`` if the
            table does not yet exist.
        """
        existing = self._load_existing_df(target)
        if existing is None or not spec.partition_scope:
            return existing
        combos = self._distinct_rows(frame, spec.partition_scope)
        matches = self._partition_filter(combos, spec.partition_scope)
        return existing.limit(0) if matches is None else existing.filter(matches)

    def _load_existing_df(self, target: ResolvedTarget) -> DataFrame | None:
        """Load the full existing DataFrame from a catalog or path target."""
        if isinstance(target, CatalogTarget):
            if not self._spark.catalog.tableExists(target.catalog_ref.ref):
                return None
            return self._spark.table(target.catalog_ref.ref)
        with contextlib.suppress(AnalysisException):
            return self._spark.read.format("delta").load(target.location.uri)
        return None

    def _historify_ops(self) -> SparkHistorifyOps:
        return SparkHistorifyOps()

    def _write_file(
        self,
        frame: DataFrame,
        spec: FileSpec,
        params_instance: Any,
        /,
        *,
        streaming: bool,
    ) -> None:
        """Write to file (CSV, JSON, Parquet), resolving alias and template."""
        _ = streaming
        resolved = self._resolve_file_spec(spec, params_instance)
        write = resolve_format_handler(resolved.format, _FILE_WRITERS)
        write(frame, resolved)

    def _delta_table(self, target: ResolvedTarget) -> DeltaTable:
        """The Delta table *target* names, by catalog name or by path."""
        if isinstance(target, CatalogTarget):
            return DeltaTable.forName(self._spark, target.catalog_ref.ref)
        return DeltaTable.forPath(self._spark, target.location.uri)

    def _sink(self, writer: Any, target: ResolvedTarget) -> None:
        """Finalize write based on target type."""
        if isinstance(target, CatalogTarget):
            writer.saveAsTable(target.catalog_ref.ref)
        else:
            writer.save(target.location.uri)


__all__ = ["SparkTargetWriter"]


def _write_delta_file(frame: DataFrame, spec: FileSpec) -> None:
    frame.write.format("delta").mode("overwrite").save(spec.path)


def _write_csv_file(frame: DataFrame, spec: FileSpec) -> None:
    csv_opts = write_options_or_default(spec.write_options, CsvWriteOptions)
    writer = (
        frame.write.mode("overwrite")
        .option("sep", csv_opts.separator)
        .option("header", str(csv_opts.has_header).lower())
    )
    for key, value in csv_opts.kwargs:
        writer = writer.option(key, str(value))
    writer.csv(spec.path)


def _write_json_file(frame: DataFrame, spec: FileSpec) -> None:
    json_opts = write_options_or_default(spec.write_options, JsonWriteOptions)
    writer = frame.write.mode("overwrite")
    for key, value in json_opts.kwargs:
        writer = writer.option(key, str(value))
    writer.json(spec.path)


def _write_parquet_file(frame: DataFrame, spec: FileSpec) -> None:
    parquet_opts = write_options_or_default(spec.write_options, ParquetWriteOptions)
    writer = frame.write.mode("overwrite").option("compression", parquet_opts.compression)
    for key, value in parquet_opts.kwargs:
        writer = writer.option(key, str(value))
    writer.parquet(spec.path)


_FILE_WRITERS: dict[Format, Callable[[DataFrame, FileSpec], None]] = {
    Format.DELTA: _write_delta_file,
    Format.CSV: _write_csv_file,
    Format.JSON: _write_json_file,
    Format.PARQUET: _write_parquet_file,
}
