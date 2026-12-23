"""Loom canonical schema types — backend-agnostic column definitions.

These types form the schema contract between the ETL framework and any
catalog or writer implementation.  They carry no dependency on Polars,
Spark, or any specific storage backend.

Primitive types
---------------
Use :class:`LoomDtype` for scalars and simple temporals::

    ColumnSchema("id",     LoomDtype.INT64)
    ColumnSchema("amount", LoomDtype.FLOAT64)
    ColumnSchema("ts",     LoomDtype.DATETIME)   # coarse — any time unit / tz

Complex / parametrised types
-----------------------------
Use the rich structural classes for nested or parametrised columns::

    # Exact temporal parameters
    ColumnSchema("ts",    DatetimeType("us", "UTC"))
    ColumnSchema("delta", DurationType("ms"))
    ColumnSchema("price", DecimalType(precision=18, scale=4))

    # Collections
    ColumnSchema("tags",   ListType(inner=LoomDtype.UTF8))
    ColumnSchema("coords", ArrayType(inner=LoomDtype.FLOAT64, width=3))

    # Struct (record) — arbitrarily nested
    ColumnSchema("address", StructType(fields=(
        StructField("street", LoomDtype.UTF8),
        StructField("zip",    LoomDtype.UTF8),
        StructField("point",  StructType(fields=(
            StructField("lat", LoomDtype.FLOAT64),
            StructField("lon", LoomDtype.FLOAT64),
        ))),
    )))

    # List of structs
    ColumnSchema("events", ListType(inner=StructType(fields=(
        StructField("ts",   DatetimeType("us", "UTC")),
        StructField("kind", LoomDtype.UTF8),
    ))))

Coarse vs exact validation
---------------------------
When a :class:`ColumnSchema` uses a coarse :class:`LoomDtype` (e.g.
``LoomDtype.DATETIME``), validation accepts any parametrisation of that
type (any time unit, any timezone).  When a structural class is used
(e.g. :class:`DatetimeType`), validation enforces exact structural
equality including inner types.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, Literal, TypeAlias, get_args

from loom.core.errors import InvalidType, InvalidUse, InvalidValue


class LoomDtype(StrEnum):
    """Canonical data types understood by loom's schema system.

    Values match Polars naming conventions to minimise translation friction
    in the Polars backend, while remaining backend-agnostic at the protocol
    level.

    For complex / parametrised types use the dedicated structural classes
    (:class:`ListType`, :class:`ArrayType`, :class:`StructType`,
    :class:`DecimalType`, :class:`DatetimeType`, :class:`DurationType`,
    :class:`CategoricalType`, :class:`EnumType`).  The enum members
    ``LIST``, ``STRUCT``, etc. are kept for coarse (unparameterised)
    schema declarations; they accept any inner type during validation.
    """

    INT8 = "Int8"
    INT16 = "Int16"
    INT32 = "Int32"
    INT64 = "Int64"
    UINT8 = "UInt8"
    UINT16 = "UInt16"
    UINT32 = "UInt32"
    UINT64 = "UInt64"

    FLOAT32 = "Float32"
    FLOAT64 = "Float64"

    UTF8 = "Utf8"
    BINARY = "Binary"

    BOOLEAN = "Boolean"

    DATE = "Date"
    DATETIME = "Datetime"
    DURATION = "Duration"
    TIME = "Time"

    LIST = "List"
    ARRAY = "Array"
    STRUCT = "Struct"
    CATEGORICAL = "Categorical"
    ENUM = "Enum"

    NULL = "Null"


@dataclass(frozen=True)
class ListType:
    """Homogeneous list column — ``List[inner]``.

    Args:
        inner: Element type.  May itself be a :class:`StructType`,
               :class:`ListType`, or any other :data:`FrameType`.

    Example::

        ListType(inner=LoomDtype.UTF8)
        ListType(inner=StructType(fields=(StructField("x", LoomDtype.INT64),)))
    """

    inner: FrameType


@dataclass(frozen=True)
class ArrayType:
    """Fixed-width array column — ``Array[inner, width]``.

    Args:
        inner: Element type.
        width: Fixed number of elements per row, at least 1.

    Raises:
        InvalidType: *width* is less than 1.

    Example::

        ArrayType(inner=LoomDtype.FLOAT64, width=3)
    """

    inner: FrameType
    width: int

    def __post_init__(self) -> None:
        if self.width < 1:
            raise InvalidType(f"ArrayType width must be at least 1, got {self.width}")


@dataclass(frozen=True)
class StructField:
    """A single named field within a :class:`StructType`.

    Args:
        name:     Field name.
        dtype:    Field type — any :data:`FrameType`.
        nullable: Whether the field accepts nulls.  Defaults to ``True``.
    """

    name: str
    dtype: FrameType
    nullable: bool = True


@dataclass(frozen=True)
class StructType:
    """Record / struct column with named fields.

    Args:
        fields: Ordered tuple of :class:`StructField` definitions.

    Example::

        StructType(fields=(
            StructField("lat", LoomDtype.FLOAT64),
            StructField("lon", LoomDtype.FLOAT64),
        ))
    """

    fields: tuple[StructField, ...]

    @classmethod
    def of_columns(cls, columns: Iterable[ColumnSchema]) -> StructType:
        """The struct whose fields are *columns*, in order, with their nullability."""
        return cls(tuple(StructField(c.name, c.dtype, c.nullable) for c in columns))


@dataclass(frozen=True)
class DecimalType:
    """Fixed-precision decimal column.

    Args:
        precision: Total number of significant digits.
        scale:     Number of digits after the decimal point; ``0`` when not given.

    Example::

        DecimalType(precision=18, scale=4)
    """

    precision: int
    scale: int = 0


TimeUnit: TypeAlias = Literal["ns", "us", "ms"]
"""The precision a datetime or a duration is counted in."""

_TIME_UNITS: Final[tuple[str, ...]] = get_args(TimeUnit)


@dataclass(frozen=True)
class _TimeCount:
    """A column that counts time units."""

    time_unit: TimeUnit = "us"

    def __post_init__(self) -> None:
        if self.time_unit not in _TIME_UNITS:
            raise InvalidType(
                f"{type(self).__name__} time_unit must be one of {', '.join(_TIME_UNITS)}, "
                f"got {self.time_unit!r}"
            )


@dataclass(frozen=True)
class DatetimeType(_TimeCount):
    """Datetime column with explicit time unit and optional timezone.

    Args:
        time_unit: ``"us"`` (microseconds, default), ``"ns"``, or ``"ms"``.
        time_zone: IANA timezone string (e.g. ``"UTC"``) or ``None`` for naive.

    Raises:
        InvalidType: *time_unit* is none of those.

    Example::

        DatetimeType("us", "UTC")
        DatetimeType("ns")          # naive, nanosecond precision
    """

    time_zone: str | None = None


@dataclass(frozen=True)
class DurationType(_TimeCount):
    """Duration (timedelta) column with explicit time unit.

    Args:
        time_unit: ``"us"`` (microseconds, default), ``"ns"``, or ``"ms"``.

    Raises:
        InvalidType: *time_unit* is none of those.

    Example::

        DurationType("ms")
    """


@dataclass(frozen=True)
class CategoricalType:
    """Dictionary-encoded categorical string column.

    Example::

        ColumnSchema("region", CategoricalType())
    """


@dataclass(frozen=True)
class EnumType:
    """Fixed-vocabulary enum column.

    Args:
        categories: Ordered tuple of allowed string values.

    Example::

        EnumType(categories=("low", "medium", "high"))
    """

    categories: tuple[str, ...]


#: Union of all valid column type representations.
#:
#: Use :class:`LoomDtype` for primitive types.  Use the structural
#: classes for complex, nested, or parametrised types.
FrameType = (
    LoomDtype
    | ListType
    | ArrayType
    | StructType
    | DecimalType
    | DatetimeType
    | DurationType
    | CategoricalType
    | EnumType
)


class SchemaNotFoundError(InvalidUse):
    """Raised when a table's schema is needed but the table does not exist.

    * A write that may create its table (append, replace, replace_partitions,
      replace_by, replace_where, upsert, historify) raises it for a missing table unless
      ``storage.missing_table_policy`` is ``"create"``, or is
      ``"schema_mode"`` (the default) and the write uses
      :attr:`~loom.core.schema.SchemaMode.OVERWRITE`.  With ``"error"`` it
      always raises.
    * An update raises it for a missing table under every policy.
    """


class SchemaError(InvalidValue):
    """Raised when a frame is incompatible with the registered table schema."""


@dataclass(frozen=True)
class ColumnSchema:
    """Backend-agnostic definition of a single table column.

    Used by :class:`~loom.etl._io.TableDiscovery` to describe table schemas
    and by backend writers to align frames before writing.

    Args:
        name:     Column name.
        dtype:    Column type — any :data:`FrameType`.  Use :class:`LoomDtype`
                  for simple scalars; use the structural classes
                  (:class:`ListType`, :class:`StructType`, :class:`DatetimeType`,
                  etc.) for complex or parametrised columns.
        nullable: Whether the column accepts null values.  Defaults to ``True``.

    Example::

        schema = (
            ColumnSchema("order_id", LoomDtype.INT64, nullable=False),
            ColumnSchema("amount",   DecimalType(precision=18, scale=4)),
            ColumnSchema("tags",     ListType(inner=LoomDtype.UTF8)),
            ColumnSchema("address",  StructType(fields=(
                StructField("street", LoomDtype.UTF8),
                StructField("zip",    LoomDtype.UTF8),
            ))),
        )
    """

    name: str
    dtype: FrameType
    nullable: bool = True
