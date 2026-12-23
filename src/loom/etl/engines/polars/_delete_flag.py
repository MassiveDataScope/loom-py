"""The source column that marks the rows an upsert deletes."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from loom.etl.declarative.target import UpsertDeleteFlagError
from loom.etl.declarative.target._table import UpsertSpec
from loom.etl.engines.polars._schema import PolarsPhysicalTable


@dataclass(frozen=True)
class DeleteFlag:
    """Name of the boolean source column that marks the rows an upsert deletes."""

    name: str

    def require_usable_in(self, frame: pl.LazyFrame, spec: UpsertSpec) -> None:
        """Check that the flag names a usable boolean column of *frame*.

        Raises:
            UpsertDeleteFlagError: The flag is blank, names an upsert option, is
                missing from *frame*, or is not boolean.
        """
        if not self.name.strip():
            raise UpsertDeleteFlagError(self.name, "must name a source column")
        conflict = spec.delete_flag_conflict
        if conflict is not None:
            raise UpsertDeleteFlagError(
                self.name,
                f"conflicts with {conflict}; the flag column is not written to the target",
            )
        self.require_boolean_in(frame.collect_schema())

    def require_boolean_in(self, schema: pl.Schema) -> None:
        """Check that *schema* has the flag as a boolean column.

        Raises:
            UpsertDeleteFlagError: The flag is missing from *schema*, or is not boolean.
        """
        if self.name not in schema:
            raise UpsertDeleteFlagError(self.name, "is missing from the source frame")
        dtype = schema[self.name]
        if dtype.base_type() != pl.Boolean:
            raise UpsertDeleteFlagError(self.name, f"must be a boolean column, got {dtype}")

    def require_absent_from(self, table: PolarsPhysicalTable) -> None:
        """Check that the stored *table* has no column named like the flag.

        Raises:
            UpsertDeleteFlagError: The target table already has a column of that name.
        """
        if table.schema().has_column(self.name):
            raise UpsertDeleteFlagError(
                self.name,
                "is also a column of the target table; the flag column is never written, "
                "so name it differently from every target column",
            )
