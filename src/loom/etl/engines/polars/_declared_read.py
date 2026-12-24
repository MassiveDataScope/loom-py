"""Apply a source's read declaration to a Polars frame."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self, cast

import polars as pl

from loom.etl.declarative.source import FileSourceSpec, JsonColumnSpec, TableSourceSpec
from loom.etl.schema._schema import ColumnSchema

from ._cast import cast_expr
from ._frame import FrameT
from ._json_decoder import JsonDecoder
from ._predicate import PolarsPredicateDialect
from .dtype import frame_type_to_polars


@dataclass(frozen=True, slots=True)
class PolarsDeclaredRead:
    """The filters, projection, casts and JSON decodes declared for a read."""

    filters: tuple[pl.Expr, ...] = ()
    columns: tuple[str, ...] = ()
    schema: tuple[ColumnSchema, ...] = ()
    json_columns: tuple[JsonColumnSpec, ...] = ()

    @classmethod
    def of(cls, spec: TableSourceSpec | FileSourceSpec, params: object) -> Self:
        """Resolve a table or file declaration for the current run."""
        filters: tuple[pl.Expr, ...] = ()
        if isinstance(spec, TableSourceSpec):
            dialect = PolarsPredicateDialect(params)
            filters = tuple(dialect.render(predicate) for predicate in spec.predicates)
        return cls(filters, spec.columns, spec.read_schema, spec.json_columns)

    def apply(self, frame: FrameT) -> FrameT:
        """Filter, select, cast and decode in order, preserving the frame kind."""
        shaped: pl.DataFrame | pl.LazyFrame = frame
        for predicate in self.filters:
            shaped = shaped.filter(predicate)
        if self.columns:
            shaped = shaped.select(list(self.columns))
        if self.schema:
            sources = shaped.collect_schema()
            targets = {column.name: frame_type_to_polars(column.dtype) for column in self.schema}
            shaped = shaped.with_columns(
                cast_expr(pl.col(name), sources.get(name, target), target)
                for name, target in targets.items()
            )
        if self.json_columns:
            shaped = shaped.with_columns(
                JsonDecoder.of(column.frame_type, column.on_mismatch).decode(
                    pl.col(column.column).cast(pl.String)
                )
                for column in self.json_columns
            )
        return cast("FrameT", shaped)
