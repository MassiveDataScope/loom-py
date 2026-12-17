"""Operators that build predicate nodes from ETL column and param references.

The node types are owned by :mod:`loom.core.expr.nodes`; this module only adds
the operator overloading used by ``col(...)`` and ``params``.
"""

from __future__ import annotations

from typing import Any

from loom.core.expr.nodes import (
    AndExpr,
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


class _ColOps:
    """Operator mixin for DSL reference types.

    Subclasses define ``__hash__`` because ``__eq__`` is overridden.
    """

    def __eq__(self, other: object) -> EqExpr:  # type: ignore[override]
        return EqExpr(left=self, right=other)

    def __ne__(self, other: object) -> NeExpr:  # type: ignore[override]
        return NeExpr(left=self, right=other)

    def __gt__(self, other: object) -> GtExpr:
        return GtExpr(left=self, right=other)

    def __ge__(self, other: object) -> GeExpr:
        return GeExpr(left=self, right=other)

    def __lt__(self, other: object) -> LtExpr:
        return LtExpr(left=self, right=other)

    def __le__(self, other: object) -> LeExpr:
        return LeExpr(left=self, right=other)

    def isin(self, values: Any) -> InExpr:
        """Return membership predicate for ``ref.isin(values)``."""
        return InExpr(ref=self, values=values)

    def between(self, low: Any, high: Any) -> AndExpr:
        """Return inclusive range predicate ``(ref >= low) & (ref <= high)``."""
        return AndExpr(left=GeExpr(left=self, right=low), right=LeExpr(left=self, right=high))

    def __and__(self, other: ExprNode) -> AndExpr:
        return AndExpr(left=self, right=other)

    def __or__(self, other: ExprNode) -> OrExpr:
        return OrExpr(left=self, right=other)

    def __invert__(self) -> NotExpr:
        return NotExpr(operand=self)


__all__ = [
    "ExprNode",
    "_ColOps",
    "EqExpr",
    "NeExpr",
    "GtExpr",
    "GeExpr",
    "LtExpr",
    "LeExpr",
    "InExpr",
    "AndExpr",
    "OrExpr",
    "NotExpr",
]
