"""Keyset predicate compilation for SQLAlchemy.

Positions follow :mod:`loom.core.stores.repository.cursor`: every sort key plus
the primary key as the final tie-breaker.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from loom.stores.sqlalchemy.values import to_comparison_value


def _column_value(column: Any, value: object) -> object:
    """``value`` as ``column`` is compared: naive UTC for a datetime against a
    ``timezone=False`` column, otherwise as a filter value is
    (:func:`~loom.stores.sqlalchemy.values.to_comparison_value`).

    Raises:
        BoundaryValidationError: ``query_validation``, for a ``time`` whose
            offset the column cannot take.
    """
    if isinstance(value, datetime) and getattr(column.type, "timezone", True) is False:
        return value.astimezone(UTC).replace(tzinfo=None)
    return to_comparison_value(column, value)


def _read_path(obj: Any, path: str) -> Any:
    value = obj
    for segment in path.split("."):
        value = getattr(value, segment)
    return value
