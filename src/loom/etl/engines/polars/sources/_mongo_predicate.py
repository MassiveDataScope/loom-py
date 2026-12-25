"""Render ETL predicates as MongoDB filters."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Final

import polars as pl
from polars.datatypes import DataTypeClass

from loom.core.expr.nodes import EqExpr, ExprNode, GeExpr, GtExpr, LeExpr, LtExpr, NeExpr
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect
from loom.etl.engines.polars.sources._mongo_bson import OBJECT_ID_TEXT

_MILLISECOND: Final = 1_000
_FLOORED: Final[Mapping[ComparisonKind, ComparisonKind]] = {
    GtExpr: GtExpr,
    GeExpr: GtExpr,
    LtExpr: LeExpr,
    LeExpr: LeExpr,
}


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


@dataclass(frozen=True, slots=True)
class MongoTruth:
    """Where a predicate is true and where it is false, as two MongoDB filters.

    Each one keeps at least the documents of its case; ``None`` keeps every document.
    A null or missing value is in neither, as in Polars.
    """

    when_true: dict[str, object] | None = None
    when_false: dict[str, object] | None = None


class MongoTablePredicateDialect(PredicateDialect[MongoTruth]):
    """Render the predicates of a ``FromTable`` with the null semantics of Polars.

    A side MongoDB cannot compare as Polars does is ``None``, and Polars decides it.
    So does it for a value stored in another type the read converts.

    Args:
        params: Parameters of the run.
        names: Stored names of each field, in the order they are read; a field
            absent here is stored under its own name.
        dtypes: Declared dtype of each field; empty for a schemaless read, whose
            predicates MongoDB alone applies and every one is rendered.
        extended_json: Whether the read unwraps Extended JSON objects.
    """

    def __init__(
        self,
        params: object,
        *,
        names: Mapping[str, tuple[str, ...]],
        dtypes: Mapping[str, pl.DataType | DataTypeClass],
        extended_json: bool = False,
    ) -> None:
        super().__init__(params)
        self._mongo = MongoPredicateDialect(params)
        self._names = names
        self._dtypes = dtypes
        self._extended_json = extended_json

    def where(self, predicates: tuple[ExprNode, ...]) -> dict[str, object]:
        """Return the filter of the documents where every predicate may be true."""
        rendered = [self.render(predicate).when_true for predicate in predicates]
        known = [each for each in rendered if each is not None]
        if len(known) > 1:
            return {"$and": known}
        return known[0] if known else {}

    def comparison(self, kind: ComparisonKind, column: str, value: object) -> MongoTruth:
        if kind is NeExpr:
            return self.not_(self.comparison(EqExpr, column, value))
        if not self._pushes(column, value):
            return MongoTruth()
        if value is None:
            return self._never(column)
        if isinstance(value, datetime) and value.microsecond % _MILLISECOND and kind in _FLOORED:
            kind = _FLOORED[kind]
            value -= timedelta(microseconds=value.microsecond % _MILLISECOND)
        forms = self._forms(value)
        return self._leaf(column, lambda name: self._compare(kind, name, forms))

    def in_(self, column: str, values: tuple[object, ...]) -> MongoTruth:
        if not all(self._pushes(column, value) for value in values):
            return MongoTruth()
        forms = tuple(form for value in values if value is not None for form in self._forms(value))
        return self._leaf(column, lambda name: self._mongo.in_(name, forms))

    def and_(self, left: MongoTruth, right: MongoTruth) -> MongoTruth:
        return MongoTruth(
            self._both(left.when_true, right.when_true),
            self._either(left.when_false, right.when_false),
        )

    def or_(self, left: MongoTruth, right: MongoTruth) -> MongoTruth:
        return MongoTruth(
            self._either(left.when_true, right.when_true),
            self._both(left.when_false, right.when_false),
        )

    def not_(self, operand: MongoTruth) -> MongoTruth:
        return MongoTruth(operand.when_false, operand.when_true)

    def _leaf(self, column: str, leaf: Callable[[str], dict[str, object]]) -> MongoTruth:
        """True where *leaf* holds; false where the value is not null and *leaf* does not.

        MongoDB holds no comparison across types, so a value the read converts is always
        in the false side and is added to the true one.
        """
        holds = self._coalesced(column, leaf)
        present: list[dict[str, object]] = [
            {name: {"$ne": None}} for name in self._names.get(column, (column,))
        ]
        not_null: dict[str, object] = present[0] if len(present) == 1 else {"$or": present}
        fails = self._mongo.and_(not_null, self._mongo.not_(holds))
        converted = self._converted(column)
        return MongoTruth({"$or": [holds, *converted]} if converted else holds, fails)

    def _converted(self, column: str) -> list[dict[str, object]]:
        """The documents whose stored value the read converts to the declared type."""
        dtype = self._dtypes.get(column)
        if dtype is None:
            return []
        types = [*self._converted_types(dtype), *(("object",) if self._extended_json else ())]
        return [{name: {"$type": types}} for name in self._names.get(column, (column,))]

    @staticmethod
    def _converted_types(dtype: pl.DataType | DataTypeClass) -> tuple[str, ...]:
        if dtype == pl.String:
            return ("number", "bool")
        if dtype == pl.Boolean or dtype.base_type() == pl.Datetime:
            return ("string", "number")
        return ("string",)

    def _never(self, column: str) -> MongoTruth:
        """A comparison with null is neither true nor false."""
        nothing = self._mongo.in_(column, ())
        return MongoTruth(nothing, nothing)

    def _both(
        self, left: dict[str, object] | None, right: dict[str, object] | None
    ) -> dict[str, object] | None:
        if left is None or right is None:
            return right if left is None else left
        return self._mongo.and_(left, right)

    def _either(
        self, left: dict[str, object] | None, right: dict[str, object] | None
    ) -> dict[str, object] | None:
        return None if left is None or right is None else self._mongo.or_(left, right)

    def _pushes(self, column: str, value: object) -> bool:
        """Whether MongoDB compares *value* with the stored values as Polars does."""
        dtype = self._dtypes.get(column)
        if dtype is None or value is None:
            return True
        match value:
            case str():
                return dtype == pl.String
            case bool():
                return dtype == pl.Boolean
            case int() | float():
                return dtype.is_integer() or dtype == pl.Float64
            case datetime():
                return dtype.base_type() == pl.Datetime
            case date():
                return dtype == pl.Date
            case _:
                return False

    @staticmethod
    def _forms(value: object) -> tuple[object, ...]:
        """The stored values that read as *value*."""
        match value:
            case str() if OBJECT_ID_TEXT.fullmatch(value):
                from bson import ObjectId

                return (value, ObjectId(value))
            case datetime() if value.microsecond % _MILLISECOND:
                return ()
            case datetime():
                return (value,)
            case date():
                return (value.isoformat(), datetime(value.year, value.month, value.day, tzinfo=UTC))
            case _:
                return (value,)

    def _compare(
        self, kind: ComparisonKind, name: str, forms: tuple[object, ...]
    ) -> dict[str, object]:
        if kind is EqExpr:
            return self._mongo.in_(name, forms)
        if len(forms) == 1:
            return self._mongo.comparison(kind, name, forms[0])
        first, second = (self._mongo.comparison(kind, name, form) for form in forms)
        return self._mongo.or_(first, second)

    def _coalesced(
        self, column: str, leaf: Callable[[str], dict[str, object]]
    ) -> dict[str, object]:
        """Apply *leaf*, which holds on no null, to the first stored name that is not null."""
        names = self._names.get(column, (column,))
        if len(names) == 1:
            return leaf(names[0])
        return {
            "$or": [
                {"$and": [*({earlier: None} for earlier in names[:index]), leaf(name)]}
                for index, name in enumerate(names)
            ]
        }


__all__ = ["MongoPredicateDialect", "MongoTablePredicateDialect", "MongoTruth"]
