"""Spark physical schema, its alignment, and the physical Delta table one write reads."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
from typing import cast

from delta.tables import DeltaTable
from pyspark.errors.exceptions.base import AnalysisException
from pyspark.sql import DataFrame, DataFrameWriter, SparkSession
from pyspark.sql import types as T

from loom.core.schema import SchemaMode
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.engines._schema_aligner import SchemaAlignmentPolicy
from loom.etl.engines.spark._schema_aligner import SparkModelSchemaAligner, SparkSchemaAligner
from loom.etl.engines.spark.dtype import frame_type_to_spark
from loom.etl.schema._schema import SchemaNotFoundError, StructType
from loom.etl.storage import CatalogLocation, PathLocation, TableLocation

__all__ = ["SparkPhysicalSchema", "SparkPhysicalTable"]


@dataclass(frozen=True)
class SparkPhysicalSchema:
    """Physical schema snapshot for a resolved Spark target.

    Args:
        schema: Native Spark StructType for write-time alignment.
        aligner: How a frame column is cast to the schema's type.
    """

    schema: T.StructType
    aligner: SparkSchemaAligner = field(default_factory=SparkSchemaAligner)

    @classmethod
    def of_model(cls, struct: StructType) -> SparkPhysicalSchema:
        """The physical schema of a model's *struct*: its fields in order, JSON text decoded."""
        return cls(
            schema=cast(T.StructType, frame_type_to_spark(struct)),
            aligner=SparkModelSchemaAligner(),
        )

    def carried_by(self, frame: DataFrame) -> SparkPhysicalSchema:
        """This schema with only the columns *frame* has."""
        carried = set(frame.columns)
        return SparkPhysicalSchema(
            schema=T.StructType([f for f in self.schema.fields if f.name in carried]),
            aligner=self.aligner,
        )

    def align(self, frame: DataFrame, mode: SchemaMode) -> DataFrame:
        """Align *frame* with this schema under *mode*."""
        return SchemaAlignmentPolicy(self.aligner).align(frame, self.schema, mode)


@dataclass(frozen=True, eq=False)
class SparkPhysicalTable:
    """The physical Delta table of one logical table, for one Spark read or write.

    The table is opened once, the first time any of its facts is asked for.
    A Spark ``DeltaTable`` reads the latest commit on each action, so its
    schema, partition columns, rows, writes and MERGE see the table as it is.

    Args:
        spark:    The session the table is opened in.
        ref:      The logical table.
        location: Where the table lives: its catalog name or its path.
    """

    spark: SparkSession
    ref: TableRef
    location: TableLocation

    def delta_table(self) -> DeltaTable:
        """The Delta table, opened the first time any fact of the table is asked for.

        Raises:
            SchemaNotFoundError: Storage held no table at :attr:`location` when it was opened.
        """
        opened = self._opened
        if opened is None:
            raise SchemaNotFoundError(f"Delta table does not exist: {self.location}")
        return opened

    def exists(self) -> bool:
        """Whether storage held the table when it was opened."""
        return self._opened is not None

    def schema(self) -> SparkPhysicalSchema:
        """The schema of the stored table at its latest commit."""
        return SparkPhysicalSchema(schema=self.delta_table().toDF().schema)

    def partition_columns(self) -> tuple[str, ...]:
        """The partition columns the Delta log records, read with one ``detail()`` query."""
        detail = self.delta_table().detail().select("partitionColumns").first()
        return tuple(detail["partitionColumns"]) if detail is not None else ()

    def refresh(self) -> None:
        """Nothing to refresh: each action on the handle reads the latest commit."""

    def scan(self) -> DataFrame:
        """The rows of the table, read at the latest commit when the frame is computed.

        Read by catalog name or Delta path, never through the handle, so a
        view or a non-Delta catalog table can be read too.
        """
        return self._access.scan()

    def save(self, writer: DataFrameWriter) -> None:
        """Finish *writer* on this table: by catalog name, or at its Delta path."""
        self._access.save(writer)

    @cached_property
    def _opened(self) -> DeltaTable | None:
        return self._access.open()

    @cached_property
    def _access(self) -> _CatalogTable | _PathTable:
        match self.location:
            case CatalogLocation(name=name):
                return _CatalogTable(self.spark, name)
            case PathLocation(uri=uri):
                return _PathTable(self.spark, uri)


@dataclass(frozen=True, slots=True)
class _CatalogTable:
    """A table Spark opens, reads and writes by its catalog name."""

    spark: SparkSession
    name: str

    def open(self) -> DeltaTable | None:
        """The Delta table, or ``None`` when the catalog holds no table by that name."""
        if not self.spark.catalog.tableExists(self.name):
            return None
        return DeltaTable.forName(self.spark, self.name)

    def scan(self) -> DataFrame:
        """The rows of the catalog table."""
        return self.spark.table(self.name)

    def save(self, writer: DataFrameWriter) -> None:
        """Finish *writer* as the catalog table."""
        writer.saveAsTable(self.name)


@dataclass(frozen=True, slots=True)
class _PathTable:
    """A table Spark opens, reads and writes at its Delta path."""

    spark: SparkSession
    uri: str

    def open(self) -> DeltaTable | None:
        """The Delta table, or ``None`` when the path holds no Delta table."""
        try:
            return DeltaTable.forPath(self.spark, self.uri)
        except AnalysisException:
            return None

    def scan(self) -> DataFrame:
        """The rows of the Delta table at the path."""
        return self.spark.read.format("delta").load(self.uri)

    def save(self, writer: DataFrameWriter) -> None:
        """Finish *writer* at the path."""
        writer.save(self.uri)
