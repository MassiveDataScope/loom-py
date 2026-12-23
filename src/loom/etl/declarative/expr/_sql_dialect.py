"""SQL rendering for source and partition predicates."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime
from typing import Any

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import EqExpr, GeExpr, GtExpr, LeExpr, LtExpr, NeExpr
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect


class SqlPredicateDialect(PredicateDialect[str]):
    """Render predicate nodes as ANSI SQL fragments."""

    _OPERATORS: dict[ComparisonKind, str] = {
        EqExpr: "=",
        NeExpr: "!=",
        GtExpr: ">",
        GeExpr: ">=",
        LtExpr: "<",
        LeExpr: "<=",
    }

    def comparison(self, kind: ComparisonKind, column: str, value: object) -> str:
        return f"{column} {self._OPERATORS[kind]} {self.literal(value)}"

    @classmethod
    def literal(cls, value: object) -> str:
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

    def in_(self, column: str, values: tuple[object, ...]) -> str:
        formatted = ", ".join(self.literal(v) for v in values)
        return f"{column} IN ({formatted})"

    def and_(self, left: str, right: str) -> str:
        return f"({left}) AND ({right})"

    def or_(self, left: str, right: str) -> str:
        return f"({left}) OR ({right})"

    def not_(self, operand: str) -> str:
        return f"NOT ({operand})"

    @classmethod
    def matching_rows(
        cls, rows: Iterable[Mapping[str, Any]], columns: tuple[str, ...], *, alias: str = ""
    ) -> str:
        """The predicate matching exactly the values of *columns* in *rows*, nulls included.

        Args:
            rows:    Distinct rows, each a mapping of column name to value.
            columns: Ordered names of the columns compared.
            alias:   Table alias prefixed to every column (``"t"`` gives
                     ``t.year = 2024``); empty for none.

        Returns:
            An ``OR`` of ``AND`` matches, one per row, where a null value matches
            with ``IS NULL``, e.g.
            ``(year = 2024 AND month IS NULL) OR (year = 2024 AND month = 2)``.

        Raises:
            InvalidValue: If *rows* or *columns* is empty, which matches no row.
        """
        rows = list(rows)
        if not rows or not columns:
            raise InvalidValue("matching_rows: needs at least one row and one column.")
        prefix = f"{alias}." if alias else ""
        clauses = [
            " AND ".join(
                f"{prefix}{column} IS NULL"
                if row[column] is None
                else f"{prefix}{column} = {cls.literal(row[column])}"
                for column in columns
            )
            for row in rows
        ]
        return " OR ".join(f"({clause})" for clause in clauses)
