"""Alignment of a frame with a table schema, shared by every engine."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Generic, TypeVar

from loom.core.schema import SchemaMode

FrameT = TypeVar("FrameT")
SchemaT = TypeVar("SchemaT")
ExprT = TypeVar("ExprT")


class SchemaAligner(ABC, Generic[FrameT, SchemaT, ExprT]):
    """Aligns a frame with a schema through the column operations of one engine."""

    def align(self, frame: FrameT, schema: SchemaT, mode: SchemaMode) -> FrameT:
        """Align *frame* with *schema* under *mode*.

        Columns of the schema are cast to its types, and the ones the frame lacks are
        added as nulls. ``STRICT`` keeps only those, the ones the frame had first.
        ``OVERWRITE`` returns the frame untouched.
        """
        if mode is SchemaMode.OVERWRITE:
            return frame

        source_types = self.column_types(frame)
        fields = self.iter_schema(schema)
        casts = [
            self.cast_column(name, dtype, source_types[name])
            for name, dtype in fields
            if name in source_types
        ]
        casts += [
            self.null_column(name, dtype) for name, dtype in fields if name not in source_types
        ]

        if casts:
            frame = self.apply_casts(frame, casts)

        if mode is SchemaMode.STRICT:
            frame = self.select_columns(frame, [name for name, _ in casts])

        return frame

    @abstractmethod
    def column_types(self, frame: FrameT) -> dict[str, Any]:
        """The type of each column of *frame*, by name."""

    @abstractmethod
    def iter_schema(self, schema: SchemaT) -> list[tuple[str, Any]]:
        """The name and type of each column of *schema*, in its order."""

    @abstractmethod
    def cast_column(self, name: str, dtype: Any, source: Any) -> tuple[str, ExprT]:
        """The expression that casts column *name* of type *source* to *dtype*."""

    @abstractmethod
    def null_column(self, name: str, dtype: Any) -> tuple[str, ExprT]:
        """The expression of an all-null column *name* of type *dtype*."""

    @abstractmethod
    def apply_casts(self, frame: FrameT, casts: list[tuple[str, ExprT]]) -> FrameT:
        """*frame* with each named expression of *casts* as a column."""

    @abstractmethod
    def select_columns(self, frame: FrameT, names: list[str]) -> FrameT:
        """*frame* with only the columns *names*, in that order."""
