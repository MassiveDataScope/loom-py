"""Column form of model values in SQLAlchemy rows.

SQLAlchemy binds ``bytes``, ``datetime``, ``date``, ``time``, ``Decimal`` and
``UUID`` natively; every other value is reduced to msgspec builtins (an
``Enum`` to its value, a struct to a dict). A JSON column holds builtins only,
so its values are reduced completely.

Repository writes have already checked offsets. Standalone row bindings and
lookup bindings validate model temporal columns and raw SQL TIME columns.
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

COLUMN_TYPE_INFO = "loom_column_type"


def _refuse_offsets(
    bindings: Iterable[tuple[Any, object]], code: ErrorCode = ErrorCode.BOUNDARY_VALIDATION
) -> None:
    violations = []
    for column, value in bindings:
        column_type = getattr(column, "info", {}).get(COLUMN_TYPE_INFO)
        sql_type = getattr(column, "type", None)
        if column_type is None and isinstance(value, time) and not is_json_column(column):
            timezone = isinstance(sql_type, Time) and bool(sql_type.timezone)
            column_type = ColumnType(ColumnKind.TIME, kwargs=(("timezone", timezone),))
        if column_type is not None and (reason := column_type.utc_offset_refusal(value)):
            violations.append((column.key, reason))
    if violations:
        ordered = tuple(sorted(violations))
        message = "; ".join(f"{name}: {reason}" for name, reason in ordered)
        raise BoundaryValidationError(message, ordered, code=code)


def to_column_row(item: object, columns: Iterable[Any]) -> dict[str, Any]:
    """Return the row *item* writes to *columns*, keyed by column name.

    Each column takes the attribute of *item* with its name. A value that is
    ``UNSET`` is left out, so the column's database default applies; every
    other value is checked against its SQL column before conversion.

    Args:
        item: A struct with one attribute per column.
        columns: SQLAlchemy columns.

    Raises:
        BoundaryValidationError: ``boundary_validation``, for a temporal value whose
            offset its column cannot take.
    """
    bindings = [
        (column, value)
        for column in columns
        if (value := getattr(item, column.name)) is not msgspec.UNSET
    ]
    _refuse_offsets(bindings)
    return {
        column.name: to_column_value(value, json=is_json_column(column))
        for column, value in bindings
    }


def to_comparison_value(column: Any, value: object) -> Any:
    """Return *value* in the form it is compared with *column*.

    An incompatible temporal comparison raises under ``query_validation``
    regardless of the value's source.

    Args:
        column: A SQLAlchemy column or mapped attribute.
        value: A filter or lookup value.

    Raises:
        BoundaryValidationError: ``query_validation``, for a temporal value whose
            offset *column* cannot take.
    """
    _refuse_offsets(((column, value),), ErrorCode.QUERY_VALIDATION)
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
