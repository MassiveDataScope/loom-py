"""Spark target writer implementing _WritePolicy hooks."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any, cast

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
)
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._history import HistorifySpec
from loom.etl.engines._format_registry import resolve_format_handler, write_options_or_default
from loom.etl.engines._merge import SOURCE_ALIAS, TARGET_ALIAS
from loom.etl.engines._write_policy import _PreparedWrite, _WritePolicy
from loom.etl.engines.spark._dtype import frame_type_to_spark
from loom.etl.engines.spark._from_json import is_json_decode_failure
from loom.etl.engines.spark._historify import SparkHistorifyOps
from loom.etl.engines.spark._schema import SparkPhysicalSchema, SparkPhysicalTable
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


class SparkTargetWriter(_WritePolicy[DataFrame, DataFrame, SparkPhysicalTable]):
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

    def _physical_table(self, target: ResolvedTarget) -> SparkPhysicalTable:
        """The physical Delta table of *target*, by catalog name or by path."""
        return SparkPhysicalTable(self._spark, target)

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
        table: SparkPhysicalTable,
        *,
        partitions: tuple[str, ...] = (),
    ) -> None:
        """Create the absent Delta *table* from *frame*."""
        writer = (
            frame.write.format("delta")
            .option("optimizeWrite", "true")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if partitions:
            writer = writer.partitionBy(*partitions)
        self._sink(writer, table.target)

    def _append(self, prepared: _PreparedWrite[DataFrame, SparkPhysicalTable]) -> None:
        """Append the prepared frame to its stored Delta table."""
        writer = prepared.frame.write.format("delta").option("optimizeWrite", "true").mode("append")
        if prepared.schema_mode is SchemaMode.EVOLVE:
            writer = writer.option("mergeSchema", "true")
        self._sink(writer, prepared.table.target)

    def _replace(self, prepared: _PreparedWrite[DataFrame, SparkPhysicalTable]) -> None:
        """Overwrite the stored Delta table with the prepared frame."""
        self._overwrite(
            prepared.frame,
            prepared.table.target,
            mode="replace",
            overwrite_schema=prepared.schema_mode is SchemaMode.OVERWRITE,
        )

    def _order_for_replace(self, frame: DataFrame, columns: tuple[str, ...]) -> DataFrame:
        """*frame* sorted by *columns* within each task, so each writes few files per partition."""
        return frame.sortWithinPartitions(*columns)

    def _replace_where(
        self,
        prepared: _PreparedWrite[DataFrame, SparkPhysicalTable],
        *,
        predicate: str,
        mode: str,
    ) -> None:
        """Overwrite the stored rows *predicate* matches with the prepared frame."""
        self._overwrite(prepared.frame, prepared.table.target, mode=mode, predicate=predicate)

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

    def _merge(
        self, prepared: _PreparedWrite[DataFrame, SparkPhysicalTable], spec: MergeSpec
    ) -> None:
        """Merge the prepared frame into its stored Delta table with one MERGE (delta-spark).

        Matched rows are updated; unmatched source rows are inserted only when
        ``spec.inserts_unmatched``.
        """
        frame, table = prepared.frame, prepared.table
        plan = self._merge_plan(frame, spec, table.target, tuple(frame.columns))
        merger = (
            table.delta_table.alias(TARGET_ALIAS)
            .merge(frame.alias(SOURCE_ALIAS), plan.predicate)
            .whenMatchedUpdate(set=cast(dict[str, str | Column], plan.update_set))
        )
        if spec.inserts_unmatched:
            merger = merger.whenNotMatchedInsert(
                values=cast(dict[str, str | Column], plan.insert_values)
            )
        merger.execute()

    def _read_existing_data(
        self,
        table: SparkPhysicalTable,
        frame: DataFrame,
        spec: HistorifySpec,
    ) -> DataFrame:
        """Read the stored Delta rows pruned to the partitions present in ``frame``.

        When ``spec.partition_scope`` is set the returned DataFrame carries a
        filter on the partition columns.  Spark's Delta scan optimizer pushes
        column-level ``isin`` predicates to file-selection at execution time —
        only the matching Parquet partition directories are opened.

        Args:
            table:  The stored Delta table; its rows are read at the latest commit.
            frame:  Incoming Spark DataFrame; partition-column values are
                    collected with a small distinct action.
            spec:   Historify spec; ``partition_scope`` carries column names.
        """
        existing = table.read()
        if not spec.partition_scope:
            return existing
        combos = self._distinct_rows(frame, spec.partition_scope)
        matches = self._partition_filter(combos, spec.partition_scope)
        return existing.limit(0) if matches is None else existing.filter(matches)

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
