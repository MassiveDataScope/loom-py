"""Shared doubles for backend tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import polars as pl
from deltalake import DeltaTable, write_deltalake

from loom.core.schema import SchemaMode
from loom.etl.declarative.expr import TableRef
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import MergeSpec
from loom.etl.declarative.target._history import HistorifySpec
from loom.etl.engines._store_connectors import StoreConnectors
from loom.etl.engines._write_policy import _PreparedWrite, _WritePolicy
from loom.etl.engines.polars._connectors import DeltaConnector
from loom.etl.engines.polars._file_reader import PolarsFileReader
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.engines.polars._table_reader import PolarsTableReader
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.engines.polars.dtype import frame_type_to_polars
from loom.etl.pipeline import ETLParams
from loom.etl.ports import SourceReader, StoreConnector, TargetWriter
from loom.etl.schema import FrameType, LoomDtype, StructType
from loom.etl.storage._config import AuditConfig, MissingTablePolicy
from loom.etl.storage._file_locator import FileLocator
from loom.testing import make
from tests.unit.etl.doubles import lake
from tests.unit.etl.engines.stored_polars_types import polars_to_frame_type

if TYPE_CHECKING:
    import pyarrow as pa


@dataclass
class RunDateParams:
    run_date: date


class NoParams(ETLParams):
    pass


@dataclass(frozen=True, slots=True)
class PassthroughSchema:
    """A physical schema that leaves every frame as it is."""

    def align(self, frame: Any, mode: SchemaMode) -> Any:
        """Return *frame* untouched."""
        return frame

    def carried_by(self, frame: Any) -> PassthroughSchema:
        """This schema, which names no column."""
        return self


@dataclass(frozen=True, slots=True)
class PassthroughTable:
    """A physical table that is present or absent, whose schema aligns nothing.

    A refresh raises *refresh_error* when one is given.
    """

    ref: TableRef
    present: bool = True
    stored_schema: PassthroughSchema = field(default_factory=PassthroughSchema)
    stored_partitions: tuple[str, ...] = ()
    refresh_error: Exception | None = None

    def exists(self) -> bool:
        """Whether the table is present."""
        return self.present

    def schema(self) -> PassthroughSchema:
        """The schema the table was built with."""
        return self.stored_schema

    def partition_columns(self) -> tuple[str, ...]:
        """The partition columns the table was built with."""
        return self.stored_partitions

    def refresh(self) -> None:
        """Raise the refresh error, if any; the table holds no handle to refresh."""
        if self.refresh_error is not None:
            raise self.refresh_error

    def scan(self) -> list[int]:
        """No stored rows: the schema of a list of ints types no column."""
        return []


class ListHistorifyOps:
    """The history operations a write policy asks of lists of ints, which hold no datetimes."""

    def datetime_columns(self, frame: list[int], cols: tuple[str, ...]) -> list[str]:
        """No column of a list of ints holds a date and time."""
        return []


class RecordingWritePolicy(_WritePolicy[list[int], list[int], PassthroughTable]):
    """A write policy over lists of ints that records each write it would make.

    Every write lands in :attr:`writes` as a tuple led by the hook's name, and
    every frame whose pinned rows were released in :attr:`released`.

    Args:
        exists:               Whether the written table is present.
        schema:               The schema of the present table.
        partition_columns:    The partition columns of the present table.
        missing_table_policy: How a missing table is handled.
        refresh_error:        What a refresh of the present table raises.
    """

    _dialect = SqlPredicateDialect

    def __init__(
        self,
        *,
        exists: bool = True,
        schema: PassthroughSchema | None = None,
        partition_columns: tuple[str, ...] = ("season",),
        missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
        refresh_error: Exception | None = None,
    ) -> None:
        super().__init__(
            locator=lake("memory://lake"),
            missing_table_policy=missing_table_policy,
        )
        self._exists = exists
        self._schema = schema or PassthroughSchema()
        self._partition_columns = partition_columns
        self._refresh_error = refresh_error
        self.writes: list[tuple[Any, ...]] = []
        self.released: list[list[int]] = []

    def table_of(self, ref: TableRef) -> PassthroughTable:
        """The physical table a write to *ref* reaches."""
        return self._physical_table(ref)

    def _physical_table(self, ref: TableRef) -> PassthroughTable:
        return PassthroughTable(
            ref,
            self._exists,
            self._schema,
            self._partition_columns,
            self._refresh_error,
        )

    def _physical_of(self, schema: StructType) -> PassthroughSchema:
        return PassthroughSchema()

    def _distinct_rows(self, frame: list[int], columns: tuple[str, ...]) -> list[dict[str, Any]]:
        return [dict.fromkeys(columns, value) for value in dict.fromkeys(frame)]

    def _equals_null_safe(self, column: str, value: Any) -> tuple[str, Any]:
        return column, value

    def _lineage_frame(self, rows: list[dict[str, Any]], columns: tuple[Any, ...]) -> Any:
        return rows

    def _materialize_for_write(self, frame: list[int], streaming: bool) -> list[int]:
        return list(frame)

    def _pin_rows(self, frame: list[int]) -> tuple[list[int], bool]:
        return frame, not frame

    def _release_pinned(self, frame: list[int]) -> None:
        self.released.append(frame)

    def _create(
        self, frame: list[int], table: PassthroughTable, *, partitions: tuple[str, ...] = ()
    ) -> None:
        self.writes.append(("create", frame, partitions))

    def _append(self, prepared: _PreparedWrite[list[int], PassthroughTable]) -> None:
        self.writes.append(("append", prepared.frame))

    def _replace(self, prepared: _PreparedWrite[list[int], PassthroughTable]) -> None:
        self.writes.append(("replace", prepared.frame, prepared.schema_mode))

    def _replace_where(
        self, prepared: _PreparedWrite[list[int], PassthroughTable], *, predicate: str, mode: str
    ) -> None:
        self.writes.append(("replace_where", prepared.frame, predicate, mode))

    def _merge(
        self, prepared: _PreparedWrite[list[int], PassthroughTable], spec: MergeSpec
    ) -> None:
        self.writes.append(("merge", prepared.frame, spec.method))

    def _read_existing_data(
        self, table: PassthroughTable, frame: list[int], spec: HistorifySpec
    ) -> list[int]:
        return [0]

    def _historify_ops(self) -> Any:
        return ListHistorifyOps()

    def _write_file(
        self, frame: list[int], spec: Any, params_instance: Any, /, *, streaming: bool
    ) -> None:
        self.writes.append(("file", frame))


class ModelEngine(Protocol):
    """What a test needs of a backend: a reader, a writer, frames, and what a table stores."""

    reader: SourceReader
    writer: TargetWriter

    def frame(
        self, columns: dict[str, list[Any]], schema: Mapping[str, LoomDtype] | None = None
    ) -> Any: ...

    def seed(
        self,
        ref: str,
        columns: dict[str, list[Any]],
        schema: Mapping[str, LoomDtype],
        partition_by: tuple[str, ...] = (),
    ) -> None: ...

    def partition_columns(self, ref: str) -> list[str]: ...

    def rows(self, frame: Any) -> list[dict[str, Any]]: ...

    def stored(self, ref: str) -> list[dict[str, Any]]: ...

    def stored_types(self, ref: str) -> dict[str, FrameType]: ...

    def read_columns(self, source: FromTable) -> list[str]: ...


@dataclass(frozen=True, slots=True)
class LakeFolder:
    """The lake kept under the local folder *root*."""

    root: Path

    def table_path(self, ref: TableRef) -> Path:
        """The Delta path of table *ref*: ``raw.orders`` is ``root/raw/orders``."""
        return self.root.joinpath(*ref.ref.split("."))

    def seed(
        self, ref: str, data: pl.DataFrame | pa.Table, partition_by: Sequence[str] = ()
    ) -> Path:
        """Create Delta table *ref* with the rows of *data*; return its path."""
        path = self.table_path(TableRef(ref))
        path.mkdir(parents=True)
        write_deltalake(str(path), data, partition_by=list(partition_by) or None)
        return path

    def rows(self, ref: str) -> pl.DataFrame:
        """The rows of Delta table *ref*."""
        return pl.scan_delta(str(self.table_path(TableRef(ref)))).collect()

    def partition_columns(self, ref: str) -> list[str]:
        """The physical partition columns of Delta table *ref*."""
        return DeltaTable(str(self.table_path(TableRef(ref)))).metadata().partition_columns

    def last_merge_metrics(self, ref: str) -> dict[str, int]:
        """The operation metrics of the last commit of Delta table *ref*."""
        last_commit = next(iter(DeltaTable(str(self.table_path(TableRef(ref)))).history(1)))
        return {k: int(v) for k, v in (last_commit.get("operationMetrics") or {}).items()}

    def writer(
        self,
        *,
        missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
        file_locator: FileLocator | None = None,
        audit_config: AuditConfig | None = None,
    ) -> PolarsTargetWriter:
        """The Polars writer of a run over this lake."""
        return PolarsTargetWriter(
            lake(self.root),
            missing_table_policy=missing_table_policy,
            file_locator=file_locator,
            audit_config=audit_config,
        )

    def reader(
        self, *stores: StoreConnector, files: FileLocator | None = None
    ) -> PolarsSourceReader:
        """The Polars reader of a run over this lake, beside the *stores* given."""
        delta = DeltaConnector(PolarsTableReader(lake(self.root)), self.writer())
        return PolarsSourceReader(StoreConnectors(delta, *stores), PolarsFileReader(files))


class StubConnector(StoreConnector):
    """A store that records what it reads and writes; it cannot stream."""

    def __init__(self, backend: str) -> None:
        self.backend = backend
        self.reads: list[tuple[Any, Any]] = []
        self.writes: list[tuple[Any, ...]] = []

    @property
    def reader(self) -> SourceReader:
        return self

    @property
    def writer(self) -> TargetWriter:
        return self

    def read(self, spec: Any, params_instance: Any, /) -> pl.LazyFrame:
        self.reads.append((spec, params_instance))
        return pl.LazyFrame({"id": [1]})

    def write(
        self,
        frame: Any,
        spec: Any,
        params_instance: Any,
        /,
        *,
        streaming: bool = False,
        write_ctx: Any = None,
    ) -> None:
        self.writes.append((frame, spec, params_instance, streaming, write_ctx))


class PolarsEngine:
    """A Polars reader and writer on one Delta root, with the helpers a model test reads it by."""

    def __init__(self, root: Path, audit: AuditConfig | None = None) -> None:
        self._lake = make(LakeFolder, root=root)
        self.reader = self._lake.reader()
        self.writer = self._lake.writer(
            missing_table_policy=MissingTablePolicy.CREATE, audit_config=audit
        )

    def frame(
        self, columns: dict[str, list[Any]], schema: Mapping[str, LoomDtype] | None = None
    ) -> pl.LazyFrame:
        """A lazy frame of *columns*, typed by *schema* when given."""
        if schema is None:
            return pl.LazyFrame(columns)
        return pl.LazyFrame(columns, {name: frame_type_to_polars(schema[name]) for name in columns})

    def seed(
        self,
        ref: str,
        columns: dict[str, list[Any]],
        schema: Mapping[str, LoomDtype],
        partition_by: tuple[str, ...] = (),
    ) -> None:
        """Write *columns* as Delta table *ref*, partitioned by *partition_by*."""
        self._lake.seed(ref, self.frame(columns, schema).collect(), partition_by)

    def partition_columns(self, ref: str) -> list[str]:
        """The physical partition columns of table *ref*."""
        return self._lake.partition_columns(ref)

    def rows(self, frame: pl.LazyFrame) -> list[dict[str, Any]]:
        """The rows of *frame*."""
        return frame.collect().to_dicts()

    def stored(self, ref: str) -> list[dict[str, Any]]:
        """The rows of table *ref*."""
        return self._lake.rows(ref).to_dicts()

    def read_columns(self, source: FromTable) -> list[str]:
        """The column names *source* reads."""
        return self.reader.read(source._to_spec("orders"), None).collect_schema().names()

    def stored_types(self, ref: str) -> dict[str, FrameType]:
        """The lake type of each column of table *ref*."""
        schema = pl.scan_delta(self._lake.table_path(TableRef(ref))).collect_schema()
        return {name: polars_to_frame_type(dtype) for name, dtype in schema.items()}


class SparkEngine:
    """A Spark reader and writer on one Delta root, with the helpers a model test reads it by."""

    def __init__(self, spark: Any, root: Path) -> None:
        from loom.etl.engines.spark._reader import SparkSourceReader
        from loom.etl.engines.spark._writer import SparkTargetWriter

        self._spark = spark
        self._lake = make(LakeFolder, root=root)
        self.reader = SparkSourceReader(spark, lake(root))
        self.writer = SparkTargetWriter(
            spark, lake(root), missing_table_policy=MissingTablePolicy.CREATE
        )

    def frame(
        self, columns: dict[str, list[Any]], schema: Mapping[str, LoomDtype] | None = None
    ) -> Any:
        """A DataFrame of *columns*, typed by *schema* when given."""
        rows = list(zip(*columns.values(), strict=True))
        if schema is None:
            return self._spark.createDataFrame(rows, list(columns))
        from pyspark.sql import types as T

        from loom.etl.engines.spark.dtype import frame_type_to_spark

        fields = [T.StructField(name, frame_type_to_spark(schema[name])) for name in columns]
        return self._spark.createDataFrame(rows, T.StructType(fields))

    def seed(
        self,
        ref: str,
        columns: dict[str, list[Any]],
        schema: Mapping[str, LoomDtype],
        partition_by: tuple[str, ...] = (),
    ) -> None:
        """Write *columns* as Delta table *ref*, partitioned by *partition_by*."""
        path = str(self._lake.table_path(TableRef(ref)))
        self.frame(columns, schema).write.format("delta").partitionBy(*partition_by).save(path)

    def partition_columns(self, ref: str) -> list[str]:
        """The physical partition columns of table *ref*."""
        path = self._lake.table_path(TableRef(ref))
        return list(self._spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["partitionColumns"])

    def rows(self, frame: Any) -> list[dict[str, Any]]:
        """The rows of *frame*, every ``timestamp`` in them a UTC instant."""
        from loom.etl.testing.spark import _UtcInstants

        return _UtcInstants.rows_of(frame)

    def stored(self, ref: str) -> list[dict[str, Any]]:
        """The rows of table *ref*."""
        return self.rows(self._stored(ref))

    def read_columns(self, source: FromTable) -> list[str]:
        """The column names *source* reads."""
        return self.reader.read(source._to_spec("orders"), None).columns

    def stored_types(self, ref: str) -> dict[str, FrameType]:
        """The lake type of each column of table *ref*."""
        from tests.unit.etl.engines.stored_spark_types import spark_to_frame_type

        return {f.name: spark_to_frame_type(f.dataType) for f in self._stored(ref).schema.fields}

    def _stored(self, ref: str) -> Any:
        """The Delta table *ref* as a DataFrame."""
        return self._spark.read.format("delta").load(str(self._lake.table_path(TableRef(ref))))
