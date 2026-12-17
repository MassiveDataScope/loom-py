"""Render ETL predicates as MongoDB filters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

from loom.core.errors import InvalidType
from loom.etl.declarative.expr._predicate_dialect import PredicateDialect, fold_predicate
from loom.etl.declarative.expr._refs import UnboundColumnRef


@dataclass(frozen=True, slots=True)
class _Literal:
    value: object


class _MongoPredicateDialect(PredicateDialect[UnboundColumnRef | _Literal | dict[str, object]]):
    """Render a folded predicate as a PyMongo filter document."""

    def column(self, name: str) -> UnboundColumnRef:
        return UnboundColumnRef(name)

    def literal(self, value: object) -> _Literal:
        return _Literal(value)

    def eq(self, left: object, right: object) -> dict[str, object]:
        return self._comparison(left, right, None)

    def ne(self, left: object, right: object) -> dict[str, object]:
        return self._comparison(left, right, "$ne")

    def gt(self, left: object, right: object) -> dict[str, object]:
        return self._comparison(left, right, "$gt")

    def ge(self, left: object, right: object) -> dict[str, object]:
        return self._comparison(left, right, "$gte")

    def lt(self, left: object, right: object) -> dict[str, object]:
        return self._comparison(left, right, "$lt")

    def le(self, left: object, right: object) -> dict[str, object]:
        return self._comparison(left, right, "$lte")

    def in_(self, ref: object, values: tuple[object, ...]) -> dict[str, object]:
        return {self._field_name(ref): {"$in": list(values)}}

    def and_(self, left: object, right: object) -> dict[str, object]:
        return {"$and": [left, right]}

    def or_(self, left: object, right: object) -> dict[str, object]:
        return {"$or": [left, right]}

    def not_(self, operand: object) -> dict[str, object]:
        return {"$nor": [operand]}

    def _comparison(self, left: object, right: object, operator: str | None) -> dict[str, object]:
        field = self._field_name(left)
        value = right.value if isinstance(right, _Literal) else right
        return {field: value if operator is None else {operator: value}}

    @staticmethod
    def _field_name(ref: object) -> str:
        if isinstance(ref, UnboundColumnRef):
            return ref.name
        value = ref.value if isinstance(ref, _Literal) else ref
        raise InvalidType(f"predicate_to_mongo: expected column reference, got {type(value)!r}")


def predicate_to_mongo(node: Any, params_instance: Any) -> dict[str, Any]:
    """Convert a predicate node to a filter for PyMongo's ``collection.find()``."""
    return cast(
        "dict[str, object]", fold_predicate(node, params_instance, _MongoPredicateDialect())
    )


__all__ = ["predicate_to_mongo"]
