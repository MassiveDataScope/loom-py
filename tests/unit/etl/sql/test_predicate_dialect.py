"""Tests for shared PredicateDialect contract."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.errors import InvalidType
from loom.core.expr.nodes import ExprNode, LtExpr
from loom.etl.declarative.expr._params import params
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind, PredicateDialect
from loom.etl.declarative.expr._refs import col
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.engines.polars._predicate import PolarsPredicateDialect
from loom.etl.engines.polars.sources._clickhouse import ClickHousePredicateDialect
from loom.etl.engines.polars.sources._dynamodb_predicate import DynamoFilterExpression
from loom.etl.engines.polars.sources._mongo_predicate import MongoPredicateDialect
from loom.testing import make
from tests.unit.etl.sql.doubles import RunDateCountriesFrozenParams


class _TraceDialect(PredicateDialect[str]):
    def comparison(self, kind: ComparisonKind, column: str, value: object) -> str:
        operator = kind.__name__.removesuffix("Expr").upper()
        return f"{operator}(C[{column}],L[{value!r}])"

    def in_(self, column: str, values: tuple[object, ...]) -> str:
        return f"IN(C[{column}],{values!r})"

    def and_(self, left: str, right: str) -> str:
        return f"AND({left},{right})"

    def or_(self, left: str, right: str) -> str:
        return f"OR({left},{right})"

    def not_(self, operand: str) -> str:
        return f"NOT({operand})"


class TestPredicateDialect:
    @pytest.mark.parametrize(
        ("node", "expected"),
        [
            (col("a") == 1, "EQ(C[a],L[1])"),
            (col("a") != 1, "NE(C[a],L[1])"),
            (col("a") > 1, "GT(C[a],L[1])"),
            (col("a") >= 1, "GE(C[a],L[1])"),
            (col("a") < 1, "LT(C[a],L[1])"),
            (col("a") <= 1, "LE(C[a],L[1])"),
            (col("a").isin((1, 2)), "IN(C[a],(1, 2))"),
            (col("a").isin([params.run_date.year, 1]), "IN(C[a],(2024, 1))"),
        ],
        ids=["eq", "ne", "gt", "ge", "lt", "le", "in", "in-with-param"],
    )
    def test_render_binary_and_in(
        self, predicate_run_params: RunDateCountriesFrozenParams, node: ExprNode, expected: str
    ) -> None:
        assert _TraceDialect(predicate_run_params).render(node) == expected

    def test_render_composition_and_param_resolution(
        self, predicate_run_params: RunDateCountriesFrozenParams
    ) -> None:
        node = (
            (col("year") == params.run_date.year) & (col("country").isin(params.countries))
        ) | ~(
            col("is_deleted") == True  # noqa: E712
        )
        result = _TraceDialect(predicate_run_params).render(node)

        assert (
            result.startswith("OR(")
            and "EQ(C[year],L[2024])" in result
            and "IN(C[country],('ES', 'FR'))" in result
            and "NOT(EQ(C[is_deleted],L[True]))" in result
        )

    def test_render_comparison_subclass_uses_its_base_kind(
        self, predicate_run_params: RunDateCountriesFrozenParams
    ) -> None:
        class _DerivedLt(LtExpr):
            pass

        node = make(_DerivedLt, left=col("a"), right=1)

        assert _TraceDialect(predicate_run_params).render(node) == "LT(C[a],L[1])"

    def test_render_unsupported_node_raises(
        self, predicate_run_params: RunDateCountriesFrozenParams
    ) -> None:
        dialect = _TraceDialect(predicate_run_params)
        node = object()

        with pytest.raises(TypeError, match=r"^predicate: unsupported node type <class 'object'>$"):
            dialect.render(node)  # type: ignore[arg-type]


class TestColumnOpValue:
    @pytest.mark.parametrize(
        "render",
        [
            lambda node, run: SqlPredicateDialect(run).render(node),
            lambda node, run: PolarsPredicateDialect(run).render(node),
            lambda node, run: MongoPredicateDialect(run).render(node),
            DynamoFilterExpression.from_predicate,
            lambda node, run: ClickHousePredicateDialect(run).render(node),
        ],
        ids=["sql", "polars", "mongo", "dynamodb", "clickhouse"],
    )
    @pytest.mark.parametrize(
        ("node", "side"),
        [
            (make(LtExpr, left=5, right=col("a")), "left"),
            (params.run_date == 5, "left"),
            (col("a") == col("b"), "right"),
            (col("a") == (col("b") == 1), "right"),
            (col("a").isin([col("b")]), "right"),
            (params.countries.isin(("ES",)), "left"),
        ],
        ids=[
            "literal-left",
            "param-left",
            "column-right",
            "expression-right",
            "column-in-isin",
            "param-receiver-isin",
        ],
    )
    def test_every_dialect_rejects_anything_but_column_op_value(
        self,
        render: Callable[[ExprNode, object], object],
        node: ExprNode,
        side: str,
        predicate_run_params: RunDateCountriesFrozenParams,
    ) -> None:
        with pytest.raises(InvalidType, match=f"^predicate: the {side} side of a comparison must"):
            render(node, predicate_run_params)
