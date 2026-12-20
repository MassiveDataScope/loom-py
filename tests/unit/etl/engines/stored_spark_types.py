"""The lake type of a column as Spark reads it from a stored table."""

from __future__ import annotations

from pyspark.sql import types as T

from loom.etl.schema import (
    DatetimeType,
    DecimalType,
    FrameType,
    ListType,
    LoomDtype,
    StructField,
    StructType,
)

_LEAVES: dict[type[T.DataType], FrameType] = {
    T.ByteType: LoomDtype.INT8,
    T.ShortType: LoomDtype.INT16,
    T.IntegerType: LoomDtype.INT32,
    T.LongType: LoomDtype.INT64,
    T.FloatType: LoomDtype.FLOAT32,
    T.DoubleType: LoomDtype.FLOAT64,
    T.StringType: LoomDtype.UTF8,
    T.BinaryType: LoomDtype.BINARY,
    T.BooleanType: LoomDtype.BOOLEAN,
    T.DateType: LoomDtype.DATE,
    T.TimestampNTZType: DatetimeType("us", None),
    T.TimestampType: DatetimeType("us", "UTC"),
}


def spark_to_frame_type(dtype: T.DataType) -> FrameType:
    """The lake type of *dtype*; a type no lake column has raises ``KeyError``."""
    match dtype:
        case T.ArrayType():
            return ListType(spark_to_frame_type(dtype.elementType))
        case T.StructType():
            return StructType(
                tuple(
                    StructField(f.name, spark_to_frame_type(f.dataType), f.nullable)
                    for f in dtype.fields
                )
            )
        case T.DecimalType():
            return DecimalType(dtype.precision, dtype.scale)
        case _:
            return _LEAVES[type(dtype)]
