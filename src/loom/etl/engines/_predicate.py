"""SQL rendering of a predicate AST, and the partition predicate both engines share.

One predicate AST (`declarative/expr/_predicate.py`) renders to a SQL string
(`predicate_to_sql`). Distinct partition rows render to a SQL predicate
(`partition_predicate`), and so do the partition values a run's params name
(`partition_values_predicate`).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime
from typing import Any

from loom.core.errors import InvalidValue
from loom.etl.declarative.expr._params import ParamExpr, resolve_param_expr
from loom.etl.declarative.expr._predicate import PredicateNode
from loom.etl.declarative.expr._predicate_dialect import PredicateDialect, fold_predicate


def sql_literal(value: Any) -> str:
    """Render a Python scalar as a SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, datetime):
        return f"'{value.isoformat()}'"
    if isinstance(value, date):
        return f"'{value.isoformat()}'"
    if isinstance(value, str):
        return f"'{value.replace(chr(39), chr(39) * 2)}'"
    return str(value)


class _SqlPredicateDialect(PredicateDialect[str]):
    """Render predicate nodes as ANSI SQL fragments."""

    def column(self, name: str) -> str:
        return name

    def literal(self, value: Any) -> str:
        return sql_literal(value)

    def eq(self, left: str, right: str) -> str:
        return f"{left} = {right}"

    def ne(self, left: str, right: str) -> str:
        return f"{left} != {right}"

    def gt(self, left: str, right: str) -> str:
        return f"{left} > {right}"

    def ge(self, left: str, right: str) -> str:
        return f"{left} >= {right}"

    def lt(self, left: str, right: str) -> str:
        return f"{left} < {right}"

    def le(self, left: str, right: str) -> str:
        return f"{left} <= {right}"

    def in_(self, ref: str, values: tuple[Any, ...]) -> str:
        formatted = ", ".join(self.literal(v) for v in values)
        return f"{ref} IN ({formatted})"

    def and_(self, left: str, right: str) -> str:
        return f"({left}) AND ({right})"

    def or_(self, left: str, right: str) -> str:
        return f"({left}) OR ({right})"

    def not_(self, operand: str) -> str:
        return f"NOT ({operand})"


_SQL_PREDICATE_DIALECT = _SqlPredicateDialect()


def predicate_to_sql(node: PredicateNode, params_instance: Any) -> str:
    """Serialise *node* to ANSI SQL predicate string."""
    return fold_predicate(node, params_instance, _SQL_PREDICATE_DIALECT)


def partition_predicate(
    rows: Iterable[Mapping[str, Any]],
    partitions: tuple[str, ...],
    *,
    alias: str = "",
) -> str:
    """The SQL predicate matching exactly the distinct partition *rows*, nulls included.

    Args:
        rows:       Distinct partition rows, each a mapping of column name to value.
        partitions: Ordered partition column names.
        alias:      Table alias prefixed to every column (``"t"`` gives
                    ``t.year = 2024``); empty for none.

    Returns:
        An ``OR`` of ``AND`` matches, one per row, where a null value matches
        with ``IS NULL``, e.g. ``(year = 2024 AND month IS NULL) OR (year = 2024 AND month = 2)``.

    Raises:
        InvalidValue: If *rows* or *partitions* is empty, which matches no partition.
    """
    rows = list(rows)
    if not rows or not partitions:
        raise InvalidValue("partition_predicate: needs at least one row and one partition column.")
    prefix = f"{alias}." if alias else ""
    clauses = [
        " AND ".join(
            f"{prefix}{column} IS NULL"
            if row[column] is None
            else f"{prefix}{column} = {sql_literal(row[column])}"
            for column in partitions
        )
        for row in rows
    ]
    return " OR ".join(f"({clause})" for clause in clauses)


def partition_values_predicate(
    values: Iterable[tuple[str, ParamExpr]], params_instance: Any
) -> str:
    """The SQL predicate matching the one partition *values* name, resolved against the params.

    Args:
        values:          Each partition column paired with the param expression of its value.
        params_instance: The run params the expressions resolve against.

    Returns:
        The predicate of the resolved partition row, a null value matching with ``IS NULL``.
    """
    row = {column: resolve_param_expr(value, params_instance) for column, value in values}
    return partition_predicate([row], tuple(row))
