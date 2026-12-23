"""The concrete PySpark dtype of a frame type."""

from __future__ import annotations

from pyspark.sql import types as T

from loom.core.errors import InvalidType
from loom.etl.schema._schema import (
    ArrayType,
    DatetimeType,
    DecimalType,
    DurationType,
    FrameType,
    ListType,
    LoomDtype,
    StructType,
)

_LOOM_TO_SPARK: dict[LoomDtype, T.DataType] = {
    LoomDtype.INT8: T.ByteType(),
    LoomDtype.INT16: T.ShortType(),
    LoomDtype.INT32: T.IntegerType(),
    LoomDtype.INT64: T.LongType(),
    LoomDtype.UINT8: T.ShortType(),
    LoomDtype.UINT16: T.IntegerType(),
    LoomDtype.UINT32: T.LongType(),
    LoomDtype.UINT64: T.LongType(),
    LoomDtype.FLOAT32: T.FloatType(),
    LoomDtype.FLOAT64: T.DoubleType(),
    LoomDtype.UTF8: T.StringType(),
    LoomDtype.BINARY: T.BinaryType(),
    LoomDtype.BOOLEAN: T.BooleanType(),
    LoomDtype.DATE: T.DateType(),
    LoomDtype.DATETIME: T.TimestampType(),
    LoomDtype.DURATION: T.LongType(),
    LoomDtype.TIME: T.LongType(),
    LoomDtype.NULL: T.NullType(),
}


def frame_type_to_spark(lt: FrameType) -> T.DataType:
    """Recursively convert a :data:`~loom.etl.schema.FrameType` to a PySpark DataType.

    Handles primitive :class:`~loom.etl.schema.LoomDtype` values as well as
    complex structural types such as :class:`~loom.etl.schema.ListType`,
    :class:`~loom.etl.schema.ArrayType`, :class:`~loom.etl.schema.StructType`,
    :class:`~loom.etl.schema.DecimalType`, :class:`~loom.etl.schema.DatetimeType`,
    and :class:`~loom.etl.schema.DurationType`.

    Args:
        lt: Any :data:`~loom.etl.schema.FrameType` value.

    Returns:
        Concrete PySpark DataType instance.

    Raises:
        InvalidType: When *lt* is not a recognized :data:`~loom.etl.schema.FrameType`.
    """
    if isinstance(lt, LoomDtype):
        return _LOOM_TO_SPARK[lt]
    if isinstance(lt, ListType):
        return T.ArrayType(frame_type_to_spark(lt.inner))
    if isinstance(lt, ArrayType):
        return T.ArrayType(frame_type_to_spark(lt.inner))
    if isinstance(lt, StructType):
        return T.StructType(
            [T.StructField(f.name, frame_type_to_spark(f.dtype)) for f in lt.fields]
        )
    if isinstance(lt, DecimalType):
        return T.DecimalType(lt.precision, lt.scale)
    if isinstance(lt, DatetimeType):
        return T.TimestampNTZType() if lt.time_zone is None else T.TimestampType()
    if isinstance(lt, DurationType):
        return T.LongType()
    raise InvalidType(f"No Spark mapping for FrameType {type(lt).__name__!r}")


__all__ = ["frame_type_to_spark"]
