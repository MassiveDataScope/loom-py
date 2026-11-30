"""Polars physical schema, the physical Delta table one write reads it from, and its commits."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any, Final, cast

import polars as pl
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError
from polars.datatypes import DataTypeClass

from loom.core.errors import InvalidType
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import SchemaMode
from loom.etl.engines._schema_aligner import SchemaAlignmentPolicy
from loom.etl.engines.polars._dtype import frame_type_to_polars
from loom.etl.engines.polars._schema_aligner import (
    PolarsFrameT,
    PolarsModelSchemaAligner,
    PolarsSchemaAligner,
)
from loom.etl.schema._schema import SchemaError, SchemaNotFoundError, StructType
from loom.etl.storage import CatalogLocation, PathLocation, TableLocation

__all__ = [
    "DeltaCommit",
    "PolarsPhysicalSchema",
    "PolarsPhysicalTable",
    "apply_schema_polars",
]


@dataclass(frozen=True)
class PolarsPhysicalSchema:
    """Physical schema snapshot for a resolved Polars target.

    Args:
        schema: Native Polars schema for write-time alignment.
        aligner: How a frame column is cast to the schema's type.
    """

    schema: pl.Schema
    aligner: PolarsSchemaAligner[Any] = field(default_factory=PolarsSchemaAligner)

    @classmethod
    def of_model(cls, struct: StructType) -> PolarsPhysicalSchema:
        """The physical schema of a model's *struct*: its fields in order, JSON text decoded."""
        polars_struct = cast(pl.Struct, frame_type_to_polars(struct))
        return cls(schema=pl.Schema(polars_struct.to_schema()), aligner=PolarsModelSchemaAligner())

    def has_column(self, name: str) -> bool:
        """Whether this schema has a column named *name*."""
        return name in self.schema

    def align(self, frame: PolarsFrameT, mode: SchemaMode) -> PolarsFrameT:
        """Align *frame* with this schema under *mode*, refusing casts that lose values.

        Raises:
            SchemaError: A column's cast to the table's type would lose its values.
        """
        if mode is not SchemaMode.OVERWRITE:
            self._refuse_lossy_casts(frame.collect_schema())
        return cast(
            PolarsFrameT, SchemaAlignmentPolicy(self.aligner).align(frame, self.schema, mode)
        )

    def _refuse_lossy_casts(self, frame_schema: pl.Schema) -> None:
        """Refuse a frame column whose cast to the table's type would lose its values.

        Refused, at any depth of a ``Struct`` or ``List``: a ``Struct`` or ``List``
        cast to ``String``, and a ``String`` cast to a ``Struct`` or ``List``. The
        check is by dtype, so an all-null ``String`` column is refused for a ``List``
        too. A top-level ``String`` column the aligner decodes as JSON text is not
        refused.

        Raises:
            SchemaError: Naming the first such column and both types.
        """
        for name, table_dtype in self.schema.items():
            frame_dtype = frame_schema.get(name)
            if frame_dtype is None:
                continue
            if self.aligner.is_json_text_target(frame_dtype, table_dtype):
                continue
            if _is_lossy(frame_dtype, table_dtype):
                raise SchemaError(
                    f"column {name!r} is {frame_dtype} in the frame and {table_dtype} in the "
                    "table; casting one to the other loses its values. Rewrite the table with "
                    "SchemaMode.OVERWRITE to change the column's type."
                )


def apply_schema_polars(
    frame: PolarsFrameT, schema: pl.Schema | None, mode: SchemaMode
) -> PolarsFrameT:
    """Align *frame* with a plain *schema*; ``None`` is a table with no schema."""
    if schema is not None:
        return PolarsPhysicalSchema(schema).align(frame, mode)
    return SchemaAlignmentPolicy(PolarsSchemaAligner[PolarsFrameT]()).align(frame, None, mode)


def _is_lossy(source: pl.DataType | DataTypeClass, target: pl.DataType | DataTypeClass) -> bool:
    if isinstance(source, pl.Struct) and isinstance(target, pl.Struct):
        fields = {field.name: field.dtype for field in source.fields}
        return any(
            field.name in fields and _is_lossy(fields[field.name], field.dtype)
            for field in target.fields
        )
    if isinstance(source, pl.List) and isinstance(target, pl.List):
        return _is_lossy(source.inner, target.inner)
    return (isinstance(source, pl.Struct | pl.List) and target == pl.String) or (
        source == pl.String and isinstance(target, pl.Struct | pl.List)
    )


_ROWS_METRIC: Final[dict[str, str]] = {"WRITE": "num_added_rows", "MERGE": "num_output_rows"}
"""The delta-rs metric holding the rows a commit wrote, per operation."""
_FILES_METRIC: Final[dict[str, str]] = {
    "WRITE": "num_added_files",
    "MERGE": "num_target_files_added",
}
"""The delta-rs metric holding the files a commit added, per operation."""


@dataclass(frozen=True, slots=True)
class DeltaCommit:
    """One commit of a Delta table, as delta-rs records it.

    Args:
        version:   The table version the commit made.
        operation: The delta-rs operation, such as ``WRITE`` or ``MERGE``.
        metrics:   The operation metrics delta-rs recorded, with snake_case keys.
    """

    version: int
    operation: str
    metrics: Mapping[str, Any]

    @classmethod
    def first_write(cls, rows: int) -> DeltaCommit:
        """The commit that created a table by writing *rows* rows: version 0."""
        return cls(version=0, operation="WRITE", metrics={_ROWS_METRIC["WRITE"]: rows})

    @property
    def rows(self) -> int | None:
        """The rows the commit wrote, when its operation records them.

        For a MERGE it is delta-rs ``num_output_rows``, which also counts the
        target rows rewritten unchanged.
        """
        key = _ROWS_METRIC.get(self.operation)
        return None if key is None else self.metrics.get(key)

    @property
    def files(self) -> int | None:
        """The files the commit added, when its operation records them."""
        key = _FILES_METRIC.get(self.operation)
        return None if key is None else self.metrics.get(key)


@dataclass(frozen=True, eq=False)
class PolarsPhysicalTable:
    """The physical Delta table of one target, for one Polars write.

    The table is opened once, the first time any of its facts is asked for;
    its schema, partition columns, rows and last commit are read from that
    handle when asked for, so after :meth:`refresh` they describe the latest
    commit. An absent table stays absent for this write.

    Args:
        ref: The logical table.
        location: The table's URI and how it is read and written.
    """

    ref: TableRef
    location: PathLocation

    @classmethod
    def of(cls, ref: TableRef, location: TableLocation) -> PolarsPhysicalTable:
        """The table *ref* at *location*, which Polars reaches by URI through delta-rs.

        Raises:
            InvalidType: *location* is a catalog table, which Polars cannot open by name.
        """
        match location:
            case PathLocation():
                return cls(ref, location)
            case CatalogLocation(name=name):
                raise InvalidType(
                    f"Polars opens Delta tables by URI; {ref.ref!r} is the catalog table "
                    f"{name!r}. Locate it with a Polars storage locator, which opens "
                    "catalog tables through Unity Catalog."
                )

    def delta_table(self) -> DeltaTable:
        """The Delta table, opened the first time any fact of the table is asked for.

        Raises:
            SchemaNotFoundError: Storage held no table at :attr:`location` when it was opened.
        """
        opened = self._opened
        if opened is None:
            raise SchemaNotFoundError(f"Delta table does not exist: {self.location.uri}")
        return opened

    def exists(self) -> bool:
        """Whether storage held the table when it was opened."""
        return self._opened is not None

    def schema(self) -> PolarsPhysicalSchema:
        """The schema of the stored table at the commit the handle holds."""
        empty = self.delta_table().schema().to_arrow().empty_table()
        return PolarsPhysicalSchema(schema=cast(pl.DataFrame, pl.from_arrow(empty)).schema)

    def partition_columns(self) -> tuple[str, ...]:
        """The columns the stored table is partitioned by, in order."""
        return tuple(self.delta_table().metadata().partition_columns)

    def refresh(self) -> None:
        """Bring the table to its latest commit; an absent table stays absent."""
        opened = self._opened
        if opened is not None:
            opened.update_incremental()

    def scan(self) -> pl.LazyFrame:
        """The rows of the table at the commit the handle holds."""
        return pl.scan_delta(self.delta_table())

    def load_last_commit(self) -> DeltaCommit:
        """The latest commit of the table at the version the handle holds."""
        table = self.delta_table()
        entry = next(iter(table.history(1)), {})
        return DeltaCommit(
            version=table.version(),
            operation=entry.get("operation", ""),
            metrics=entry.get("operationMetrics") or {},
        )

    @cached_property
    def _opened(self) -> DeltaTable | None:
        try:
            return DeltaTable(
                self.location.uri, storage_options=self.location.storage_options or None
            )
        except TableNotFoundError:
            return None
