"""Polars schema aligner implementation."""

from __future__ import annotations

from typing import Any, TypeVar

import polars as pl
from polars.datatypes import DataTypeClass as _DataTypeClass

from loom.etl.engines._schema_aligner import SchemaAligner
from loom.etl.schema._json_fit import JsonMismatch
from loom.etl.schema._schema import StructType

from ._cast import cast_expr
from ._json_decoder import JsonDecoder

PolarsFrameT = TypeVar("PolarsFrameT", pl.LazyFrame, pl.DataFrame)


class PolarsSchemaAligner(SchemaAligner[PolarsFrameT, pl.Schema, pl.Expr]):
    """Aligns a lazy or an eager frame; the aligner is the frame type it was built for.

    Polars methods return DataFrame|LazyFrame in stubs; ty cannot tie them back
    to the frame TypeVar, so those returns carry a ty ignore.
    """

    def column_types(self, frame: PolarsFrameT) -> dict[str, Any]:
        return dict(frame.collect_schema())

    def iter_schema(self, schema: pl.Schema) -> list[tuple[str, Any]]:
        return [(name, dtype) for name, dtype in schema.items()]

    def cast_column(
        self, name: str, dtype: pl.DataType | _DataTypeClass, source: pl.DataType | _DataTypeClass
    ) -> tuple[str, pl.Expr]:
        """Cast a column of type *source* to *dtype*."""
        return name, self._cast_expr(pl.col(name), source, dtype)

    def is_json_text_target(
        self, source: pl.DataType | _DataTypeClass, dtype: pl.DataType | _DataTypeClass
    ) -> bool:
        """Whether a column of type *source* is cast to *dtype* by decoding it; never by default."""
        return False

    def _cast_expr(
        self,
        expr: pl.Expr,
        source: pl.DataType | _DataTypeClass,
        dtype: pl.DataType | _DataTypeClass,
    ) -> pl.Expr:
        if isinstance(dtype, pl.Struct):
            fields = source.to_schema() if isinstance(source, pl.Struct) else {}
            field_exprs = [
                self._cast_expr(
                    expr.struct.field(f.name), fields.get(f.name, f.dtype), f.dtype
                ).alias(f.name)
                for f in dtype.fields
            ]
            return pl.struct(field_exprs)
        return cast_expr(expr, source, dtype)

    def null_column(self, name: str, dtype: pl.DataType | _DataTypeClass) -> tuple[str, pl.Expr]:
        return name, pl.lit(None).cast(dtype)

    def apply_casts(self, frame: PolarsFrameT, casts: list[tuple[str, pl.Expr]]) -> PolarsFrameT:
        return frame.with_columns(  # ty: ignore[invalid-explicit-return]
            [expr.alias(name) for name, expr in casts]
        )

    def select_columns(self, frame: PolarsFrameT, names: list[str]) -> PolarsFrameT:
        return frame.select(names)  # ty: ignore[invalid-explicit-return]


class PolarsModelSchemaAligner(PolarsSchemaAligner[PolarsFrameT]):
    """Aligns to a model's schema, where a text column is JSON for a struct or list field.

    Args:
        model: The fields of the model, whose types JSON text is decoded to.
    """

    def __init__(self, model: StructType) -> None:
        self._field_types = {field.name: field.dtype for field in model.fields}

    def cast_column(
        self, name: str, dtype: pl.DataType | _DataTypeClass, source: pl.DataType | _DataTypeClass
    ) -> tuple[str, pl.Expr]:
        """Cast a column; JSON text becomes the struct or list the model declares for it.

        Raises:
            JsonRefusal: When the frame is consumed, a value in JSON text does not fit the
                type the model declares for it.
        """
        if self.is_json_text_target(source, dtype):
            decoder = JsonDecoder.of(self._field_types[name], JsonMismatch.FAIL)
            return name, decoder.decode(pl.col(name))
        return super().cast_column(name, dtype, source)

    def is_json_text_target(
        self, source: pl.DataType | _DataTypeClass, dtype: pl.DataType | _DataTypeClass
    ) -> bool:
        """Whether a column of type *source* is JSON text for the struct or list *dtype*."""
        return source == pl.String and isinstance(dtype, pl.Struct | pl.List)
