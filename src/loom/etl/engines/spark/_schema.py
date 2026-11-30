"""Spark physical schema, its alignment, and the physical Delta table one write reads."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from functools import cached_property
from typing import cast

from delta.tables import DeltaTable
from pyspark.errors.exceptions.base import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from loom.etl.declarative.target import SchemaMode
from loom.etl.engines._schema_aligner import SchemaAlignmentPolicy
from loom.etl.engines.spark._dtype import frame_type_to_spark
from loom.etl.engines.spark._schema_aligner import SparkModelSchemaAligner, SparkSchemaAligner
from loom.etl.schema._schema import SchemaNotFoundError, StructType
from loom.etl.storage.routing import CatalogTarget, ResolvedTarget

_log = logging.getLogger(__name__)

__all__ = ["apply_schema_spark", "SparkPhysicalSchema", "SparkPhysicalTable"]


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

    def align(self, frame: DataFrame, mode: SchemaMode) -> DataFrame:
        """Align *frame* with this schema under *mode*."""
        return SchemaAlignmentPolicy(self.aligner).align(frame, self.schema, mode)


@dataclass(frozen=True, eq=False)
class SparkPhysicalTable:
    """The physical Delta table of one target, for one Spark write.

    The table is opened once, the first time a write asks whether it exists;
    its schema and partition columns load the first time a write asks for
    them, from that handle. A Spark ``DeltaTable`` reads the latest commit on
    each action, so a write, a MERGE and a read through it see the table as it is.

    Args:
        spark:  The session the table is opened in.
        target: Where the table lives: its catalog name or its path.
    """

    spark: SparkSession
    target: ResolvedTarget

    @property
    def exists(self) -> bool:
        """Whether storage holds the table."""
        return self._opened is not None

    @property
    def delta_table(self) -> DeltaTable:
        """The opened Delta table.

        Raises:
            SchemaNotFoundError: Storage holds no table for :attr:`target`.
        """
        opened = self._opened
        if opened is None:
            raise SchemaNotFoundError(f"Delta table does not exist: {self.target}")
        return opened

    @property
    def schema(self) -> SparkPhysicalSchema:
        """The schema of the stored table."""
        return self._schema

    @property
    def partition_columns(self) -> tuple[str, ...]:
        """The partition columns the Delta log records.

        The first read runs one Delta ``detail()`` query.
        """
        return self._partition_columns

    def refresh(self) -> None:
        """Nothing to refresh: each action on the handle reads the latest commit."""

    def read(self) -> DataFrame:
        """The rows of the table, read at the latest commit when the frame is computed."""
        return self.delta_table.toDF()

    @cached_property
    def _opened(self) -> DeltaTable | None:
        if isinstance(self.target, CatalogTarget):
            name = self.target.catalog_ref.ref
            if not self.spark.catalog.tableExists(name):
                return None
            return DeltaTable.forName(self.spark, name)
        try:
            return DeltaTable.forPath(self.spark, self.target.location.uri)
        except AnalysisException:
            return None

    @cached_property
    def _schema(self) -> SparkPhysicalSchema:
        return SparkPhysicalSchema(schema=self.delta_table.toDF().schema)

    @cached_property
    def _partition_columns(self) -> tuple[str, ...]:
        detail = self.delta_table.detail().select("partitionColumns").first()
        return tuple(detail["partitionColumns"]) if detail is not None else ()


def apply_schema_spark(
    frame: DataFrame,
    schema: T.StructType | None,
    mode: SchemaMode,
) -> DataFrame:
    return SchemaAlignmentPolicy(SparkSchemaAligner()).align(frame, schema, mode)
