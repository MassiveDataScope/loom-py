"""Shared predicate fold with pluggable render dialects."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterator
from dataclasses import dataclass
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
_COMPARISON_KINDS: tuple[ComparisonKind, ...] = (EqExpr, NeExpr, GtExpr, GeExpr, LtExpr, LeExpr)
_UNSUPPORTED_NODE = "predicate: unsupported node type {!r}"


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
            case EqExpr() | NeExpr() | GtExpr() | GeExpr() | LtExpr() | LeExpr():
                kind = next(kind for kind in _COMPARISON_KINDS if isinstance(node, kind))
                return self.comparison(kind, self._column(node.left), self._value(node.right))
            case _:
                raise InvalidType(_UNSUPPORTED_NODE.format(type(node)))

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

    @classmethod
    def _column(cls, term: object) -> str:
        if not isinstance(term, UnboundColumnRef):
            raise InvalidType(
                f"predicate: the left side of a comparison must be col(...), got {term!r}"
            )
        return term.name

    @staticmethod
    def _operand(term: object) -> Any:
        if isinstance(term, BoolOps) and not isinstance(term, ParamExpr):
            raise InvalidType(
                f"predicate: the right side of a comparison must be a value or params.x, "
                f"got {term!r}; compare columns in the step"
            )
        return term

    def _value(self, term: object) -> Any:
        term = self._operand(term)
        return term.resolve(self._params) if isinstance(term, ParamExpr) else term

    def _values(self, values: object) -> tuple[object, ...]:
        return tuple(self._value(item) for item in self._value(values))


@dataclass(frozen=True, slots=True)
class PredicateRefs:
    """Column and parameter references in a declaration's predicates."""

    predicates: tuple[ExprNode, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        """Column names in order of first appearance."""
        return tuple(
            dict.fromkeys(
                leaf.name for leaf in self._leaves() if isinstance(leaf, UnboundColumnRef)
            )
        )

    @property
    def params(self) -> tuple[ParamExpr, ...]:
        """Parameter references in order of appearance."""
        return tuple(leaf for leaf in self._leaves() if isinstance(leaf, ParamExpr))

    def _leaves(self) -> Iterator[object]:
        for predicate in self.predicates:
            yield from self._walk(predicate)

    @classmethod
    def _walk(cls, node: ExprNode) -> Iterator[object]:
        match node:
            case AndExpr(left=left, right=right) | OrExpr(left=left, right=right):
                yield from cls._walk(left)
                yield from cls._walk(right)
            case NotExpr(operand=operand):
                yield from cls._walk(operand)
            case InExpr(ref=ref, values=values):
                PredicateDialect._column(ref)
                yield ref
                values = PredicateDialect._operand(values)
                if isinstance(values, ParamExpr):
                    yield values
                else:
                    yield from (PredicateDialect._operand(value) for value in values)
            case EqExpr() | NeExpr() | GtExpr() | GeExpr() | LtExpr() | LeExpr():
                PredicateDialect._column(node.left)
                yield node.left
                yield PredicateDialect._operand(node.right)
            case _:
                raise InvalidType(_UNSUPPORTED_NODE.format(type(node)))


__all__ = ["PredicateDialect", "PredicateRefs"]
