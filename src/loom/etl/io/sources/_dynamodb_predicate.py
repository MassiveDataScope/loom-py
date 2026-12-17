"""Render ETL predicates as DynamoDB filter expressions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, cast

from loom.core.errors import InvalidType, InvalidValue
from loom.core.plugins.optional import MissingExtraError
from loom.etl.declarative.expr._params import ParamExpr, resolve_param_expr
from loom.etl.declarative.expr._predicate_dialect import PredicateDialect, fold_predicate
from loom.etl.declarative.expr._refs import UnboundColumnRef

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


@dataclass(frozen=True, slots=True)
class _Literal:
    value: object


class _DynamoPredicateDialect(PredicateDialect[UnboundColumnRef | _Literal | str]):
    """Render one filter and allocate its name and value aliases in fold order."""

    __slots__ = ("names", "values", "_params", "_serializer")

    def __init__(self, params: Any) -> None:
        if _ddb_types is None:
            raise MissingExtraError(__name__, "aws", "boto3")
        self.names: dict[str, str] = {}
        self.values: dict[str, dict[str, Any]] = {}
        self._params = params
        self._serializer = _ddb_types.TypeSerializer()

    def column(self, name: str) -> UnboundColumnRef:
        return UnboundColumnRef(name)

    def literal(self, value: object) -> _Literal:
        return _Literal(value)

    def eq(self, left: object, right: object) -> str:
        return self._comparison(left, right, "=")

    def ne(self, left: object, right: object) -> str:
        return self._comparison(left, right, "<>")

    def gt(self, left: object, right: object) -> str:
        return self._comparison(left, right, ">")

    def ge(self, left: object, right: object) -> str:
        return self._comparison(left, right, ">=")

    def lt(self, left: object, right: object) -> str:
        return self._comparison(left, right, "<")

    def le(self, left: object, right: object) -> str:
        return self._comparison(left, right, "<=")

    def in_(self, ref: object, values: tuple[object, ...]) -> str:
        if not values:
            raise InvalidValue("predicate_to_dynamo: IN requires at least one value.")
        placeholders = ", ".join(
            self._value_alias(
                resolve_param_expr(value, self._params) if isinstance(value, ParamExpr) else value
            )
            for value in values
        )
        return f"{self._name_alias(ref)} IN ({placeholders})"

    def and_(self, left: object, right: object) -> str:
        return f"({left}) AND ({right})"

    def or_(self, left: object, right: object) -> str:
        return f"({left}) OR ({right})"

    def not_(self, operand: object) -> str:
        return f"NOT ({operand})"

    def _comparison(self, left: object, right: object, operator: str) -> str:
        name = self._name_alias(left)
        value = right.value if isinstance(right, _Literal) else right
        return f"{name} {operator} {self._value_alias(value)}"

    def _name_alias(self, ref: object) -> str:
        if not isinstance(ref, UnboundColumnRef):
            value = ref.value if isinstance(ref, _Literal) else ref
            raise InvalidType(
                f"predicate_to_dynamo: expected column reference, got {type(value)!r}"
            )
        alias = f"#n{len(self.names)}"
        self.names[alias] = ref.name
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


def predicate_to_dynamo(node: Any, params_instance: Any) -> DynamoFilterExpression:
    """Convert a predicate node to a filter expression and aliases for DynamoDB."""
    dialect = _DynamoPredicateDialect(params_instance)
    expression = cast("str", fold_predicate(node, params_instance, dialect))
    return DynamoFilterExpression(expression, dialect.names, dialect.values)


__all__ = ["DynamoFilterExpression", "predicate_to_dynamo"]
