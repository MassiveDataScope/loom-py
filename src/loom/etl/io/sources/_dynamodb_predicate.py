"""Render ETL predicates as DynamoDB filter expressions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import EqExpr, ExprNode, GeExpr, GtExpr, LeExpr, LtExpr, NeExpr
from loom.core.plugins.optional import MissingExtraError
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect

try:
    from boto3.dynamodb import types as _ddb_types  # type: ignore[import-untyped]
except ImportError:  # pragma: no cover
    _ddb_types = None


@dataclass(frozen=True)
class DynamoFilterExpression:
    """Compiled DynamoDB filter — expression string plus aliased names/values.

    Attribute names are always aliased (``#n0``, ``#n1``, ...) and values are
    always placeholders (``:v0``, ``:v1``, ...) so DynamoDB reserved words
    never break the expression.

    Args:
        expression:       ``FilterExpression`` string, e.g. ``"#n0 = :v0"``.
        attribute_names:  ``ExpressionAttributeNames`` mapping alias → name.
        attribute_values: ``ExpressionAttributeValues`` mapping placeholder →
                          DynamoDB AttributeValue dict (already serialized).
    """

    expression: str
    attribute_names: dict[str, str]
    attribute_values: dict[str, dict[str, Any]]

    @classmethod
    def from_predicate(cls, node: ExprNode, params: object) -> DynamoFilterExpression:
        """Compile a predicate and its aliases for a DynamoDB filter."""
        dialect = _DynamoPredicateDialect(params)
        expression = dialect.render(node)
        return cls(expression, dialect.names, dialect.values)


class _DynamoPredicateDialect(PredicateDialect[str]):
    """Render one filter and allocate its name and value aliases in fold order."""

    __slots__ = ("names", "values", "_serializer")

    _OPERATORS: dict[ComparisonKind, str] = {
        EqExpr: "=",
        NeExpr: "<>",
        GtExpr: ">",
        GeExpr: ">=",
        LtExpr: "<",
        LeExpr: "<=",
    }

    def __init__(self, params: object) -> None:
        super().__init__(params)
        if _ddb_types is None:
            raise MissingExtraError(__name__, "aws", "boto3")
        self.names: dict[str, str] = {}
        self.values: dict[str, dict[str, Any]] = {}
        self._serializer = _ddb_types.TypeSerializer()

    def comparison(self, kind: ComparisonKind, column: str, value: object) -> str:
        name = self._name_alias(column)
        return f"{name} {self._OPERATORS[kind]} {self._value_alias(value)}"

    def in_(self, column: str, values: tuple[object, ...]) -> str:
        if not values:
            raise InvalidValue("predicate_to_dynamo: IN requires at least one value.")
        placeholders = ", ".join(self._value_alias(value) for value in values)
        return f"{self._name_alias(column)} IN ({placeholders})"

    def and_(self, left: str, right: str) -> str:
        return f"({left}) AND ({right})"

    def or_(self, left: str, right: str) -> str:
        return f"({left}) OR ({right})"

    def not_(self, operand: str) -> str:
        return f"NOT ({operand})"

    def _name_alias(self, column: str) -> str:
        alias = f"#n{len(self.names)}"
        self.names[alias] = column
        return alias

    def _value_alias(self, value: object) -> str:
        placeholder = f":v{len(self.values)}"
        self.values[placeholder] = self._serializer.serialize(self._to_dynamo_value(value))
        return placeholder

    def _to_dynamo_value(self, value: object) -> object:
        """Coerce Python values to types accepted by boto3's ``TypeSerializer``."""
        if isinstance(value, float):
            return Decimal(str(value))
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        if isinstance(value, dict):
            return {str(key): self._to_dynamo_value(item) for key, item in value.items()}
        if isinstance(value, (list, tuple, set, frozenset)):
            return [self._to_dynamo_value(item) for item in value]
        return value


__all__ = ["DynamoFilterExpression"]
