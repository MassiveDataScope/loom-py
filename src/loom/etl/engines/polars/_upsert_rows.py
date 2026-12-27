"""The source rows of one Polars upsert."""

from __future__ import annotations

from dataclasses import dataclass, replace

import polars as pl

from loom.etl.declarative.target._table import UpsertSpec
from loom.etl.engines.polars._delete_flag import DeleteFlag
from loom.etl.engines.polars._schema import PolarsPhysicalSchema


@dataclass(frozen=True)
class UpsertRows:
    """The lazy source frame of one upsert, and the spec that writes it.

    Args:
        frame: The source rows, with the delete-flag column when the spec names one.
        spec:  The upsert written.

    Raises:
        UpsertDeleteFlagError: The spec's delete flag is not usable in the frame.
    """

    frame: pl.LazyFrame
    spec: UpsertSpec

    def __post_init__(self) -> None:
        flag = self.spec.delete_flag
        if flag is not None:
            DeleteFlag(flag).require_usable_in(self.frame, self.spec)

    def require_flag_absent_from(self, schema: PolarsPhysicalSchema) -> None:
        """Check that the target *schema* has no column named like the delete flag.

        Raises:
            UpsertDeleteFlagError: The schema has a column of that name.
        """
        flag = self.spec.delete_flag
        if flag is not None:
            DeleteFlag(flag).require_absent_from(schema)

    def rows_to_insert(self) -> pl.LazyFrame:
        """The rows a missing table is created from: unflagged, without the flag column.

        A null flag is false.
        """
        flag = self.spec.delete_flag
        if flag is None:
            return self.frame
        return self.frame.filter(~pl.col(flag).fill_null(False)).drop(flag)

    def collect_as(self, schema: PolarsPhysicalSchema) -> pl.DataFrame:
        """Every row aligned to *schema*, collected once; the flag stays a boolean column.

        Raises:
            SchemaError: A column's cast to the schema's type would lose its values.
        """
        flag = self.spec.delete_flag
        if flag is not None:
            dtypes: dict[str, pl.DataType] = {**schema.schema, flag: pl.Boolean()}
            schema = replace(schema, schema=pl.Schema(dtypes))
        return schema.align(self.frame, self.spec.schema_mode).collect()
