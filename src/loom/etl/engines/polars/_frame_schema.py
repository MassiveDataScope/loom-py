"""The schema of a Polars frame, read without executing it."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from loom.etl.schema._schema import SchemaError


@dataclass(frozen=True)
class PolarsFrameSchema:
    """Schema of a Polars frame."""

    schema: pl.Schema

    @classmethod
    def of(cls, frame: pl.LazyFrame | pl.DataFrame) -> PolarsFrameSchema:
        """The schema of *frame*; a lazy frame is not executed."""
        return cls(frame.collect_schema())

    @property
    def null_columns(self) -> tuple[str, ...]:
        """Names of the ``Null``-typed columns."""
        return tuple(name for name, dtype in self.schema.items() if isinstance(dtype, pl.Null))

    def require_storable(self) -> None:
        """Refuse a ``Null``-typed column, which Delta Lake cannot store.

        Raises:
            SchemaError: Naming every ``Null``-typed column and the full frame schema.
        """
        null_cols = self.null_columns
        if not null_cols:
            return
        schema_repr = "\n".join(f"  {n}: {d}" for n, d in self.schema.items())
        raise SchemaError(
            f"Delta Lake does not support the Null dtype. "
            f"Column(s) with Null dtype: {list(null_cols)}.\n"
            f"Cast each column to its intended type before writing "
            f"(use an explicit schema declaration or .cast() in the pipeline step).\n"
            f"Full frame schema:\n{schema_repr}"
        )
