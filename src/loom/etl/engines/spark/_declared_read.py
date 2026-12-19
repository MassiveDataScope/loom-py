"""Apply a source's read declaration to a Spark frame."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.source import FileSourceSpec, TableSourceSpec

from ._dtype import frame_type_to_spark
from ._from_json import json_decoded


@dataclass(frozen=True, slots=True)
class SparkDeclaredRead:
    """The filters, projection, casts and JSON decodes declared for a read."""

    _spec: TableSourceSpec | FileSourceSpec | None = None
    _params: object = None

    @classmethod
    def of(cls, spec: TableSourceSpec | FileSourceSpec, params: object) -> Self:
        """Bind a table or file declaration to the current run parameters."""
        return cls(spec, params)

    def apply(self, df: DataFrame) -> DataFrame:
        """Filter, select, cast and decode in order without executing the frame."""
        spec = self._spec
        if spec is None:
            return df
        if isinstance(spec, TableSourceSpec):
            dialect = SqlPredicateDialect(self._params)
            for predicate in spec.predicates:
                df = df.filter(dialect.render(predicate))
        if spec.columns:
            df = df.select(list(spec.columns))
        for column in spec.read_schema:
            cast_column = F.col(column.name).cast(frame_type_to_spark(column.dtype))
            df = df.withColumn(column.name, cast_column)
        for json_column in spec.json_columns:
            decoded = json_decoded(
                json_column.column,
                frame_type_to_spark(json_column.frame_type),
                json_column.on_mismatch,
            )
            df = df.withColumn(json_column.column, decoded)
        return df
