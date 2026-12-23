"""The lake type of a column as Polars reads it from a stored table."""

from __future__ import annotations

import polars as pl

from loom.etl.schema import (
    DatetimeType,
    DecimalType,
    FrameType,
    ListType,
    LoomDtype,
    StructField,
    StructType,
)

_LEAVES: dict[type[pl.DataType], LoomDtype] = {
    pl.Int8: LoomDtype.INT8,
    pl.Int16: LoomDtype.INT16,
    pl.Int32: LoomDtype.INT32,
    pl.Int64: LoomDtype.INT64,
    pl.Float32: LoomDtype.FLOAT32,
    pl.Float64: LoomDtype.FLOAT64,
    pl.String: LoomDtype.UTF8,
    pl.Binary: LoomDtype.BINARY,
    pl.Boolean: LoomDtype.BOOLEAN,
    pl.Date: LoomDtype.DATE,
}


def polars_to_frame_type(dtype: pl.DataType) -> FrameType:
    """The lake type of *dtype*; a type no lake column has raises ``KeyError``."""
    match dtype:
        case pl.List():
            return ListType(polars_to_frame_type(dtype.inner))
        case pl.Struct():
            return StructType(
                tuple(StructField(f.name, polars_to_frame_type(f.dtype)) for f in dtype.fields)
            )
        case pl.Decimal():
            return DecimalType(dtype.precision, dtype.scale)
        case pl.Datetime():
            return DatetimeType(dtype.time_unit, dtype.time_zone)
        case _:
            return _LEAVES[type(dtype)]
