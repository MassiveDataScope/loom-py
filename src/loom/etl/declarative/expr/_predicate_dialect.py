"""Shared predicate fold with pluggable render dialects."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterator
from typing import Any, Generic, TypeAlias, TypeVar

from loom.core.errors import InvalidType
from loom.core.expr.nodes import (
    AndExpr,
    BoolOps,
    EqExpr,
    ExprNode,
    GeExpr,
    GtExpr,
    InExpr,
    LeExpr,
    LtExpr,
    NeExpr,
    NotExpr,
    OrExpr,
)
from loom.etl.declarative.expr._params import ParamExpr
from loom.etl.declarative.expr._refs import UnboundColumnRef

T = TypeVar("T")
ComparisonKind: TypeAlias = type[EqExpr | NeExpr | GtExpr | GeExpr | LtExpr | LeExpr]


class PredicateDialect(ABC, Generic[T]):
    """Render a source predicate for one store, with the run params resolved."""

    def __init__(self, params: object) -> None:
        self._params = params

    def render(self, node: ExprNode) -> T:
        """Render the predicate, evaluating operands from left to right."""
        match node:
            case AndExpr(left=left, right=right):
                return self.and_(self.render(left), self.render(right))
            case OrExpr(left=left, right=right):
                return self.or_(self.render(left), self.render(right))
            case NotExpr(operand=operand):
                return self.not_(self.render(operand))
            case InExpr(ref=ref, values=values):
                return self.in_(self._column(ref), self._values(values))
            case EqExpr():
                kind: ComparisonKind = EqExpr
            case NeExpr():
                kind = NeExpr
            case GtExpr():
                kind = GtExpr
            case GeExpr():
                kind = GeExpr
            case LtExpr():
                kind = LtExpr
            case LeExpr():
                kind = LeExpr
            case _:
                raise InvalidType(f"fold_predicate: unsupported node type {type(node)!r}")
        return self.comparison(kind, self._column(node.left), self._value(node.right))

    @abstractmethod
    def comparison(self, kind: ComparisonKind, column: str, value: object) -> T: ...

    @abstractmethod
    def in_(self, column: str, values: tuple[object, ...]) -> T: ...

    @abstractmethod
    def and_(self, left: T, right: T) -> T: ...

    @abstractmethod
    def or_(self, left: T, right: T) -> T: ...

    @abstractmethod
    def not_(self, operand: T) -> T: ...

    @staticmethod
    def _column(term: object) -> str:
        if not isinstance(term, UnboundColumnRef):
            raise InvalidType(
                f"predicate: the left side of a comparison must be col(...), got {term!r}"
            )
        return term.name

    def _value(self, term: object) -> Any:
        if isinstance(term, ParamExpr):
            return term.resolve(self._params)
        if isinstance(term, BoolOps):
            raise InvalidType(
                f"predicate: the right side of a comparison must be a value or params.x, "
                f"got {term!r}; compare columns in the step"
            )
        return term

    def _values(self, values: object) -> tuple[object, ...]:
        return tuple(self._value(item) for item in self._value(values))


def columns_in(*predicates: ExprNode) -> tuple[str, ...]:
    """The columns the predicates refer to, in order of appearance, once each."""
    return tuple(dict.fromkeys(name for node in predicates for name in _columns(node)))


def _columns(node: ExprNode) -> Iterator[str]:
    match node:
        case AndExpr(left=left, right=right) | OrExpr(left=left, right=right):
            yield from _columns(left)
            yield from _columns(right)
        case NotExpr(operand=operand):
            yield from _columns(operand)
        case InExpr(ref=ref):
            yield from _column_name(ref)
        case (
            EqExpr(left=left, right=right)
            | NeExpr(left=left, right=right)
            | GtExpr(left=left, right=right)
            | GeExpr(left=left, right=right)
            | LtExpr(left=left, right=right)
            | LeExpr(left=left, right=right)
        ):
            yield from _column_name(left)
            yield from _column_name(right)
        case _:
            raise InvalidType(f"columns_in: unsupported node type {type(node)!r}")


def _column_name(term: Any) -> Iterator[str]:
    if isinstance(term, UnboundColumnRef):
        yield term.name


__all__ = ["PredicateDialect", "columns_in"]
