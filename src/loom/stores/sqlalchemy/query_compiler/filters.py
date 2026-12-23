"""SQLAlchemy filter policy for a mapped model."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from sqlalchemy import and_, or_
from sqlalchemy.sql.expression import ClauseElement

from loom.core.errors import InvalidValue
from loom.core.stores.repository.query import FilterGroup, FilterOp, FilterSpec
from loom.stores.sqlalchemy.query_compiler.errors import UnsafeFilterError
from loom.stores.sqlalchemy.query_compiler.paths import resolve_column
from loom.stores.sqlalchemy.query_compiler.subquery import compile_exists, compile_not_exists
from loom.stores.sqlalchemy.values import to_comparison_value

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


class FilterCompiler:
    """Compile filters for a mapped model with an optional field allowlist."""

    def __init__(self, sa_model: type[Any], allowed_fields: frozenset[str]) -> None:
        self._sa_model = sa_model
        self._allowed_fields = allowed_fields

    def compile(self, group: FilterGroup) -> Any:
        """Compile a :class:`FilterGroup` into a SQLAlchemy boolean clause.

        Args:
            group: Filter group to compile.

        Returns:
            A SQLAlchemy clause element (``and_`` or ``or_``).

        Raises:
            UnsafeFilterError: If a field is not in ``allowed_fields``.
            FilterPathError: If a field path cannot be resolved.
            BoundaryValidationError: ``query_validation``, for a ``time`` whose
                offset the compared column cannot take.
        """
        clauses = [self._compile_spec(spec) for spec in group.filters]
        if group.op == "OR":
            return or_(*clauses)
        return and_(*clauses)

    def _compile_spec(self, spec: FilterSpec) -> Any:
        root_field = spec.field.split(".")[0]
        if self._allowed_fields and root_field not in self._allowed_fields:
            raise UnsafeFilterError(root_field)

        if spec.op == FilterOp.EXISTS:
            return compile_exists(self._sa_model, spec.field)
        if spec.op == FilterOp.NOT_EXISTS:
            return compile_not_exists(self._sa_model, spec.field)

        col = resolve_column(self._sa_model, spec.field)
        return self._apply_op(col, spec.op, spec.value)

    @staticmethod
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
