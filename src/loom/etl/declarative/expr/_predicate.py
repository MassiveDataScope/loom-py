"""Operators that build predicate nodes from ETL column and param references.

The node types are owned by :mod:`loom.core.expr.nodes`; this module only adds
the operator overloading used by ``col(...)`` and ``params``.
"""

from __future__ import annotations

from typing import Any

from loom.core.expr.nodes import AndExpr, CompareOps, GeExpr, LeExpr


class _ColOps(CompareOps):
    """Operator mixin for the ETL ``col(...)`` and ``params`` reference types.

    Subclasses define ``__hash__`` because ``__eq__`` is overridden.
    """

    def between(self, low: Any, high: Any) -> AndExpr:
        """Return inclusive range predicate ``(ref >= low) & (ref <= high)``."""
        return AndExpr(left=GeExpr(left=self, right=low), right=LeExpr(left=self, right=high))


__all__ = ["_ColOps"]
