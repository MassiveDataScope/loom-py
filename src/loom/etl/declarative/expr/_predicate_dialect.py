"""Shared predicate fold with pluggable render dialects."""

from __future__ import annotations

from collections.abc import Iterator
from functools import singledispatch
from typing import Any, Protocol, TypeVar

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


class PredicateDialect(Protocol[T]):
    """Backend renderer for predicate fold output type ``T``."""

    def column(self, name: str) -> T: ...

    def literal(self, value: Any) -> T: ...

    def eq(self, left: T, right: T) -> T: ...

    def ne(self, left: T, right: T) -> T: ...

    def gt(self, left: T, right: T) -> T: ...

    def ge(self, left: T, right: T) -> T: ...

    def lt(self, left: T, right: T) -> T: ...

    def le(self, left: T, right: T) -> T: ...

    def in_(self, ref: T, values: tuple[Any, ...]) -> T: ...

    def and_(self, left: T, right: T) -> T: ...

    def or_(self, left: T, right: T) -> T: ...

    def not_(self, operand: T) -> T: ...


def fold_predicate(node: ExprNode, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    """Fold a predicate AST with a backend dialect, resolving params from *params_instance*."""
    return _fold(node, params_instance, dialect)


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


@singledispatch
def _fold(node: object, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    raise InvalidType(f"fold_predicate: unsupported node type {type(node)!r}")


def _column(term: Any, dialect: PredicateDialect[T]) -> T:
    if not isinstance(term, UnboundColumnRef):
        raise InvalidType(
            f"predicate: the left side of a comparison must be col(...), got {term!r}"
        )
    return dialect.column(term.name)


def _resolved(term: Any, params_instance: Any) -> Any:
    if isinstance(term, ParamExpr):
        return term.resolve(params_instance)
    if isinstance(term, BoolOps):
        raise InvalidType(
            f"predicate: the right side of a comparison must be a value or params.x, "
            f"got {term!r}; compare columns in the step"
        )
    return term


def _value(term: Any, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return dialect.literal(_resolved(term, params_instance))


def _in_values(values: Any, params_instance: Any) -> tuple[Any, ...]:
    return tuple(_resolved(item, params_instance) for item in _resolved(values, params_instance))


def _binary(
    op: str,
    left: Any,
    right: Any,
    params_instance: Any,
    dialect: PredicateDialect[T],
) -> T:
    lhs = _column(left, dialect)
    rhs = _value(right, params_instance, dialect)
    if op == "eq":
        return dialect.eq(lhs, rhs)
    if op == "ne":
        return dialect.ne(lhs, rhs)
    if op == "gt":
        return dialect.gt(lhs, rhs)
    if op == "ge":
        return dialect.ge(lhs, rhs)
    if op == "lt":
        return dialect.lt(lhs, rhs)
    if op == "le":
        return dialect.le(lhs, rhs)
    raise InvalidType("fold_predicate: unsupported binary operator")


@_fold.register(EqExpr)
def _(node: EqExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return _binary("eq", node.left, node.right, params_instance, dialect)


@_fold.register(NeExpr)
def _(node: NeExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return _binary("ne", node.left, node.right, params_instance, dialect)


@_fold.register(GtExpr)
def _(node: GtExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return _binary("gt", node.left, node.right, params_instance, dialect)


@_fold.register(GeExpr)
def _(node: GeExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return _binary("ge", node.left, node.right, params_instance, dialect)


@_fold.register(LtExpr)
def _(node: LtExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return _binary("lt", node.left, node.right, params_instance, dialect)


@_fold.register(LeExpr)
def _(node: LeExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return _binary("le", node.left, node.right, params_instance, dialect)


@_fold.register(InExpr)
def _(node: InExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    ref = _column(node.ref, dialect)
    return dialect.in_(ref, _in_values(node.values, params_instance))


@_fold.register(AndExpr)
def _(node: AndExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return dialect.and_(
        _fold(node.left, params_instance, dialect),
        _fold(node.right, params_instance, dialect),
    )


@_fold.register(OrExpr)
def _(node: OrExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return dialect.or_(
        _fold(node.left, params_instance, dialect),
        _fold(node.right, params_instance, dialect),
    )


@_fold.register(NotExpr)
def _(node: NotExpr, params_instance: Any, dialect: PredicateDialect[T]) -> T:
    return dialect.not_(_fold(node.operand, params_instance, dialect))


__all__ = ["PredicateDialect", "columns_in", "fold_predicate"]
