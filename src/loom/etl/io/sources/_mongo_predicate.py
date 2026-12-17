"""Render ETL predicates as MongoDB filters."""

from __future__ import annotations

from loom.core.expr.nodes import EqExpr, GeExpr, GtExpr, LeExpr, LtExpr, NeExpr
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect


class MongoPredicateDialect(PredicateDialect[dict[str, object]]):
    """Render predicates as filter documents for PyMongo's collection.find."""

    _OPERATORS: dict[ComparisonKind, str | None] = {
        EqExpr: None,
        NeExpr: "$ne",
        GtExpr: "$gt",
        GeExpr: "$gte",
        LtExpr: "$lt",
        LeExpr: "$lte",
    }

    def comparison(self, kind: ComparisonKind, column: str, value: object) -> dict[str, object]:
        operator = self._OPERATORS[kind]
        return {column: value if operator is None else {operator: value}}

    def in_(self, column: str, values: tuple[object, ...]) -> dict[str, object]:
        return {column: {"$in": list(values)}}

    def and_(self, left: dict[str, object], right: dict[str, object]) -> dict[str, object]:
        return {"$and": [left, right]}

    def or_(self, left: dict[str, object], right: dict[str, object]) -> dict[str, object]:
        return {"$or": [left, right]}

    def not_(self, operand: dict[str, object]) -> dict[str, object]:
        return {"$nor": [operand]}


__all__ = ["MongoPredicateDialect"]
