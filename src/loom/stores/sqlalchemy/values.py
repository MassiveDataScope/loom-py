"""Column form of model values in SQLAlchemy rows.

SQLAlchemy binds ``bytes``, ``datetime``, ``date``, ``time``, ``Decimal`` and
``UUID`` natively; every other value is reduced to msgspec builtins (an
``Enum`` to its value, a struct to a dict). A JSON column holds builtins only,
so its values are reduced completely.

Repository writes have already checked offsets. Standalone row bindings and
lookup bindings retain validation for SQL TIME columns outside that write path.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import time
from typing import Any

import msgspec
from sqlalchemy import JSON, Time

from loom.core.errors import BoundaryValidationError
from loom.core.errors.codes import ErrorCode
from loom.core.model.convert import to_column_value
from loom.core.model.types import ColumnKind, ColumnType

_OFFSET_REFUSED = "time must not carry a UTC offset"
_OFFSET_REQUIRED = "time must carry a UTC offset"
_TIME_TYPES = (
    ColumnType(ColumnKind.TIME),
    ColumnType(ColumnKind.TIME, kwargs=(("timezone", True),)),
)


def _time_offset_refusal(column: Any, value: object) -> str | None:
    if not isinstance(value, time) or is_json_column(column):
        return None
    column_type = getattr(column, "type", None)
    temporal_type = _TIME_TYPES[isinstance(column_type, Time) and bool(column_type.timezone)]
    if not temporal_type.has_wrong_utc_offset(value):
        return None
    return _OFFSET_REQUIRED if temporal_type.takes_utc_offset else _OFFSET_REFUSED


def to_column_row(item: object, columns: Iterable[Any]) -> dict[str, Any]:
    """Return the row *item* writes to *columns*, keyed by column name.

    Each column takes the attribute of *item* with its name. A value that is
    ``UNSET`` is left out, so the column's database default applies; every
    other value is checked against its SQL column before conversion.

    Args:
        item: A struct with one attribute per column.
        columns: SQLAlchemy columns.

    Raises:
        BoundaryValidationError: ``boundary_validation``, for a ``time`` whose
            offset its column cannot take.
    """
    bindings = [
        (column, value)
        for column in columns
        if (value := getattr(item, column.name)) is not msgspec.UNSET
    ]
    violations = tuple(
        sorted(
            (column.key, reason)
            for column, value in bindings
            if (reason := _time_offset_refusal(column, value)) is not None
        )
    )
    if violations:
        message = "; ".join(f"{name}: {reason}" for name, reason in violations)
        raise BoundaryValidationError(message, violations)
    return {
        column.name: to_column_value(value, json=is_json_column(column))
        for column, value in bindings
    }


def to_comparison_value(column: Any, value: object) -> Any:
    """Return *value* in the form it is compared with *column*.

    An incompatible SQL TIME comparison raises under ``query_validation``
    regardless of the value's source.

    Args:
        column: A SQLAlchemy column or mapped attribute.
        value: A filter or lookup value.

    Raises:
        BoundaryValidationError: ``query_validation``, for a ``time`` whose
            offset *column* cannot take.
    """
    reason = _time_offset_refusal(column, value)
    if reason is not None:
        raise BoundaryValidationError(
            f"{column.key}: {reason}", ((column.key, reason),), code=ErrorCode.QUERY_VALIDATION
        )
    return to_column_value(value, json=is_json_column(column))


def is_json_column(column: object) -> bool:
    """Whether *column*, a SQLAlchemy column or mapped attribute, holds JSON.

    ``JSON`` and the dialect types derived from it (Postgres ``JSONB``) count.
    """
    return isinstance(getattr(column, "type", None), JSON)


__all__ = [
    "is_json_column",
    "to_column_row",
    "to_comparison_value",
]
