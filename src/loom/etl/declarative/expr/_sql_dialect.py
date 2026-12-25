"""SQL rendering for source and partition predicates."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime
from typing import Any, ClassVar, override

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import EqExpr, GeExpr, GtExpr, LeExpr, LtExpr, NeExpr
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect


class SqlPredicateDialect(PredicateDialect[str]):
    """Render predicate nodes as ANSI SQL fragments."""

    _IDENTIFIER_QUOTE: ClassVar[str] = '"'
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
    def quote_identifier(cls, name: str) -> str:
        """Quote a column name, or a dotted path to a nested field part by part.

        Args:
            name: Column name; a dot separates a column from its field.

        Returns:
            Each part between the dialect's quotes, a quote inside it doubled.
        """
        mark = cls._IDENTIFIER_QUOTE
        return ".".join(f"{mark}{part.replace(mark, mark * 2)}{mark}" for part in name.split("."))

    @classmethod
    @override
    def _column(cls, term: object) -> str:
        return cls.quote_identifier(PredicateDialect._column(term))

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
                     ``t."year" = 2024``); empty for none.

        Returns:
            An ``OR`` of ``AND`` matches, one per row, where a null value matches
            with ``IS NULL``, e.g.
            ``("year" = 2024 AND "month" IS NULL) OR ("year" = 2024 AND "month" = 2)``.

        Raises:
            InvalidValue: If *rows* or *columns* is empty, which matches no row.
        """
        rows = list(rows)
        if not rows or not columns:
            raise InvalidValue("matching_rows: needs at least one row and one column.")
        prefix = f"{alias}." if alias else ""
        names = {column: f"{prefix}{cls.quote_identifier(column)}" for column in columns}
        clauses = [
            " AND ".join(
                f"{name} IS NULL" if row[column] is None else f"{name} = {cls.literal(row[column])}"
                for column, name in names.items()
            )
            for row in rows
        ]
        return " OR ".join(f"({clause})" for clause in clauses)
