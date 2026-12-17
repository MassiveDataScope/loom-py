"""Predicate AST → Polars expression converter.

Translates a :data:`~loom.core.expr.nodes.ExprNode` tree into a
``polars.Expr`` so it can be passed to ``LazyFrame.filter()``.

Polars' lazy optimizer then pushes the filter into the PyArrow dataset
scanner, which performs:

* **Partition pruning** — entire partition directories whose column values
  do not match the predicate are skipped before any I/O.
* **Row-group pruning** — Parquet row groups whose column statistics
  (min/max) exclude the predicate are skipped within each file.
* **Row-level filtering** — remaining rows are filtered in-memory.

The combined effect means a ``WHERE year = 2024`` predicate on a table
partitioned by ``year`` scans only the relevant partition files — no full
table scan in memory.

See https://delta-io.github.io/delta-rs/api/delta_table/#deltalake.DeltaTable.to_pyarrow_dataset
See https://docs.pola.rs/api/python/stable/reference/lazyframe/api/polars.LazyFrame.filter.html
"""

from __future__ import annotations

from collections.abc import Callable

import polars as pl

from loom.core.expr.nodes import EqExpr, GeExpr, GtExpr, LeExpr, LtExpr, NeExpr
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect


class PolarsPredicateDialect(PredicateDialect[pl.Expr]):
    """Render predicate nodes as Polars expressions for lazy filters."""

    _OPERATORS: dict[ComparisonKind, Callable[[pl.Expr, pl.Expr], pl.Expr]] = {
        EqExpr: pl.Expr.eq,
        NeExpr: pl.Expr.ne,
        GtExpr: pl.Expr.gt,
        GeExpr: pl.Expr.ge,
        LtExpr: pl.Expr.lt,
        LeExpr: pl.Expr.le,
    }

    def comparison(self, kind: ComparisonKind, column: str, value: object) -> pl.Expr:
        return self._OPERATORS[kind](pl.col(column), pl.lit(value))

    def in_(self, column: str, values: tuple[object, ...]) -> pl.Expr:
        return pl.col(column).is_in(list(values))

    def and_(self, left: pl.Expr, right: pl.Expr) -> pl.Expr:
        return left & right

    def or_(self, left: pl.Expr, right: pl.Expr) -> pl.Expr:
        return left | right

    def not_(self, operand: pl.Expr) -> pl.Expr:
        return ~operand
