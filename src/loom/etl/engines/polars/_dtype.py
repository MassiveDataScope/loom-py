"""The concrete Polars dtype of a frame type."""

from __future__ import annotations

from typing import Literal, cast

import polars as pl

from loom.core.errors import InvalidType
from loom.etl.schema._schema import (
    ArrayType,
    CategoricalType,
    DatetimeType,
    DecimalType,
    DurationType,
    EnumType,
    FrameType,
    ListType,
    LoomDtype,
    StructType,
)

_LOOM_TO_POLARS: dict[LoomDtype, type[pl.DataType]] = {
    LoomDtype.INT8: pl.Int8,
    LoomDtype.INT16: pl.Int16,
    LoomDtype.INT32: pl.Int32,
    LoomDtype.INT64: pl.Int64,
    LoomDtype.UINT8: pl.UInt8,
    LoomDtype.UINT16: pl.UInt16,
    LoomDtype.UINT32: pl.UInt32,
    LoomDtype.UINT64: pl.UInt64,
    LoomDtype.FLOAT32: pl.Float32,
    LoomDtype.FLOAT64: pl.Float64,
    LoomDtype.UTF8: pl.String,
    LoomDtype.BINARY: pl.Binary,
    LoomDtype.BOOLEAN: pl.Boolean,
    LoomDtype.DATE: pl.Date,
    LoomDtype.DATETIME: pl.Datetime,
    LoomDtype.DURATION: pl.Duration,
    LoomDtype.TIME: pl.Time,
    LoomDtype.NULL: pl.Null,
}

_STRUCTURAL_DTYPES: frozenset[LoomDtype] = frozenset(
    {
        LoomDtype.LIST,
        LoomDtype.ARRAY,
        LoomDtype.STRUCT,
        LoomDtype.CATEGORICAL,
        LoomDtype.ENUM,
    }
)


def frame_type_to_polars(lt: FrameType) -> pl.DataType:
    """Recursively convert a :data:`~loom.etl.schema.FrameType` to a concrete Polars DataType.

    Returns an *instance* (not a class) so it can be used directly in
    ``pl.col(...).cast(...)`` and ``pl.lit(None).cast(...)``.

    Args:
        lt: Any :data:`~loom.etl.schema.FrameType` value.

    Returns:
        Concrete Polars DataType instance.

    Raises:
        InvalidType: If *lt* is a coarse structural :class:`~loom.etl.schema.LoomDtype`
                   (e.g. ``LoomDtype.LIST``) whose inner type is unknown.
                   Use :class:`~loom.etl.schema.ListType`,
                   :class:`~loom.etl.schema.StructType`, etc. instead.
    """
    if isinstance(lt, LoomDtype):
        return _loom_primitive_to_polars(lt)
    if isinstance(lt, (DatetimeType, DurationType)):
        return _loom_temporal_to_polars(lt)
    if isinstance(lt, ListType):
        return pl.List(frame_type_to_polars(lt.inner))
    if isinstance(lt, ArrayType):
        return pl.Array(frame_type_to_polars(lt.inner), lt.width)
    if isinstance(lt, StructType):
        return pl.Struct([pl.Field(f.name, frame_type_to_polars(f.dtype)) for f in lt.fields])
    if isinstance(lt, DecimalType):
        return pl.Decimal(lt.precision, lt.scale)
    if isinstance(lt, CategoricalType):
        return pl.Categorical()
    if isinstance(lt, EnumType):
        return pl.Enum(list(lt.categories))
    raise InvalidType(f"Unknown FrameType: {type(lt).__qualname__}")


def _loom_primitive_to_polars(lt: LoomDtype) -> pl.DataType:
    if lt in _STRUCTURAL_DTYPES:
        raise InvalidType(
            f"LoomDtype.{lt} is a coarse structural type without inner-type information. "
            "Use the rich FrameType classes (ListType, StructType, ArrayType, …) "
            "to define complex column types."
        )
    return _LOOM_TO_POLARS[lt]()


def _loom_temporal_to_polars(lt: DatetimeType | DurationType) -> pl.DataType:
    time_unit = cast(
        Literal["ns", "us", "ms"],
        lt.time_unit if lt.time_unit in ("ns", "us", "ms") else "us",
    )
    if isinstance(lt, DurationType):
        return pl.Duration(time_unit)
    return pl.Datetime(time_unit, lt.time_zone)
