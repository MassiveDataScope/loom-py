"""Render ETL predicates as MongoDB filters."""

from __future__ import annotations

from collections.abc import Callable, Mapping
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


class MongoTablePredicateDialect(PredicateDialect[dict[str, object] | None]):
    """Render the predicates of a ``FromTable`` for MongoDB to narrow what Polars filters.

    A filter keeps every document whose predicate is true in Polars and rejects every
    one where it is false, so it also holds under ``not``. A predicate that cannot
    promise that renders as ``None`` and is left to Polars.

    Args:
        params: Parameters of the run.
        names: Stored names of each field, in the order they are read; a field
            absent here is stored under its own name.
        dtypes: Declared dtype of each field; empty for a schemaless read, whose
            predicates MongoDB alone applies.
    """

    def __init__(
        self,
        params: object,
        *,
        names: Mapping[str, tuple[str, ...]],
        dtypes: Mapping[str, pl.DataType | DataTypeClass],
    ) -> None:
        super().__init__(params)
        self._mongo = MongoPredicateDialect(params)
        self._names = names
        self._dtypes = dtypes

    def where(self, predicates: tuple[ExprNode, ...]) -> dict[str, object]:
        """Return the filter of the predicates MongoDB can apply, ``{}`` for none."""
        rendered = [each for each in map(self.render, predicates) if each is not None]
        if len(rendered) > 1:
            return {"$and": rendered}
        return rendered[0] if rendered else {}

    def comparison(
        self, kind: ComparisonKind, column: str, value: object
    ) -> dict[str, object] | None:
        if not self._pushes(column, value):
            return None
        if isinstance(value, datetime) and value.microsecond % _MILLISECOND and kind in _FLOORED:
            kind = _FLOORED[kind]
            value -= timedelta(microseconds=value.microsecond % _MILLISECOND)
        forms = self._forms(value)
        return self._coalesced(column, lambda name: self._compare(kind, name, forms))

    def in_(self, column: str, values: tuple[object, ...]) -> dict[str, object] | None:
        if not all(self._pushes(column, value) for value in values):
            return None
        forms = tuple(form for value in values for form in self._forms(value))
        return self._coalesced(column, lambda name: self._mongo.in_(name, forms))

    def and_(
        self, left: dict[str, object] | None, right: dict[str, object] | None
    ) -> dict[str, object] | None:
        return None if left is None or right is None else self._mongo.and_(left, right)

    def or_(
        self, left: dict[str, object] | None, right: dict[str, object] | None
    ) -> dict[str, object] | None:
        return None if left is None or right is None else self._mongo.or_(left, right)

    def not_(self, operand: dict[str, object] | None) -> dict[str, object] | None:
        return None if operand is None else self._mongo.not_(operand)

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
                return dtype.is_integer() or dtype.is_float()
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
        if len(forms) == 1:
            return self._mongo.comparison(kind, name, forms[0])
        if kind is EqExpr:
            return self._mongo.in_(name, forms)
        if kind is NeExpr:
            return {name: {"$nin": list(forms)}}
        first, second = (self._mongo.comparison(kind, name, form) for form in forms)
        return self._mongo.or_(first, second)

    def _coalesced(
        self, column: str, leaf: Callable[[str], dict[str, object]]
    ) -> dict[str, object]:
        """Apply *leaf* to the first of the stored names of *column* that is not null."""
        names = self._names.get(column, (column,))
        if len(names) == 1:
            return leaf(names[0])
        branches: list[dict[str, object]] = []
        for index, name in enumerate(names):
            terms: list[dict[str, object]] = [{earlier: None} for earlier in names[:index]]
            if index < len(names) - 1:
                terms.append({name: {"$ne": None}})
            branches.append({"$and": [*terms, leaf(name)]})
        return {"$or": branches}


__all__ = ["MongoPredicateDialect", "MongoTablePredicateDialect"]
