"""Apply a source's read declaration to a Spark frame."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from loom.etl.declarative.source import FileSourceSpec, JsonColumnSpec, TableSourceSpec
from loom.etl.engines._predicate import SqlPredicateDialect
from loom.etl.schema._schema import ColumnSchema

from ._dtype import frame_type_to_spark
from ._from_json import json_decoded


@dataclass(frozen=True, slots=True)
class SparkDeclaredRead:
    """The filters, projection, casts and JSON decodes declared for a read."""

    filters: tuple[str, ...] = ()
    columns: tuple[str, ...] = ()
    schema: tuple[ColumnSchema, ...] = ()
    json_columns: tuple[JsonColumnSpec, ...] = ()

    @classmethod
    def of(cls, spec: TableSourceSpec | FileSourceSpec, params: object) -> Self:
        """Resolve a table or file declaration for the current run."""
        filters: tuple[str, ...] = ()
        if isinstance(spec, TableSourceSpec):
            dialect = SqlPredicateDialect(params)
            filters = tuple(dialect.render(predicate) for predicate in spec.predicates)
        return cls(filters, spec.columns, spec.read_schema, spec.json_columns)

    def apply(self, df: DataFrame) -> DataFrame:
        """Filter, select, cast and decode in order without executing the frame."""
        for predicate in self.filters:
            df = df.filter(predicate)
        if self.columns:
            df = df.select(list(self.columns))
        for column in self.schema:
            cast_column = F.col(column.name).cast(frame_type_to_spark(column.dtype))
            df = df.withColumn(column.name, cast_column)
        for json_column in self.json_columns:
            decoded = json_decoded(
                json_column.column,
                frame_type_to_spark(json_column.frame_type),
                json_column.on_mismatch,
            )
            df = df.withColumn(json_column.column, decoded)
        return df
