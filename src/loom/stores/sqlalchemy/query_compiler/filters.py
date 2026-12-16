"""FilterSpec → SQLAlchemy WHERE clause compiler."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from sqlalchemy.sql.expression import ClauseElement

from loom.core.errors import InvalidValue
from loom.core.stores.repository.query import FilterOp
from loom.stores.sqlalchemy.values import to_comparison_value

_RELATION_OPS = frozenset([FilterOp.EXISTS, FilterOp.NOT_EXISTS])
_SIMPLE_OPS: dict[FilterOp, Callable[[Any, Any], Any]] = {
    FilterOp.EQ: lambda col, value: col == value,
    FilterOp.NE: lambda col, value: col != value,
    FilterOp.GT: lambda col, value: col > value,
    FilterOp.GTE: lambda col, value: col >= value,
    FilterOp.LT: lambda col, value: col < value,
    FilterOp.LTE: lambda col, value: col <= value,
    FilterOp.IN: lambda col, value: col.in_(value),
    FilterOp.LIKE: lambda col, value: col.like(value),
    FilterOp.ILIKE: lambda col, value: col.ilike(value),
    FilterOp.IS_NULL: lambda col, _value: col.is_(None),
}


def _apply_op(col: Any, op: FilterOp, value: Any) -> Any:
    """Apply *op*, converting *value* as the repository converts a value it writes.

    A ``time`` whose offset the column cannot take is refused, as
    :func:`to_comparison_value` refuses it. A SQLAlchemy expression, and an
    ``IN`` value that is a string or not iterable, reach SQLAlchemy as they
    are.

    Raises:
        InvalidValue: If *op* is not a supported operator.
        BoundaryValidationError: ``query_validation``, for a refused ``time``.
    """
    handler = _SIMPLE_OPS.get(op)
    if handler is None:
        raise InvalidValue("op is not a supported FilterOp")
    if isinstance(value, ClauseElement):
        return handler(col, value)
    if op is not FilterOp.IN:
        return handler(col, to_comparison_value(col, value))
    if isinstance(value, str | bytes) or not isinstance(value, Iterable):
        return handler(col, value)
    return handler(col, [to_comparison_value(col, item) for item in value])
