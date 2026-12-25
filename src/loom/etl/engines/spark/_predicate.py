"""Spark SQL rendering of predicate nodes."""

from __future__ import annotations

from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect


class SparkPredicateDialect(SqlPredicateDialect):
    """Render predicate nodes as Spark SQL, where a backslash escapes inside text."""

    _IDENTIFIER_QUOTE = "`"
    _ESCAPES = str.maketrans({"\\": "\\\\", "'": "\\'"})

    @classmethod
    def literal(cls, value: object) -> str:
        """Render a Python scalar as a Spark SQL literal, its ``${...}`` not substituted."""
        if not isinstance(value, str):
            return super().literal(value)
        return f"'{value.translate(cls._ESCAPES).replace('${', '$\\{')}'"
