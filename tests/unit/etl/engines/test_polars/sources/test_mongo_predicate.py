"""Tests for MongoPredicateDialect."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.etl.declarative.expr import col
from loom.etl.engines.polars.sources._mongo_predicate import MongoPredicateDialect
from loom.testing import make


@dataclass
class StatusYearParams:
    status: str = "active"
    year: int = 2024


NO_PARAMS: Any = None


_DIALECT = MongoPredicateDialect(NO_PARAMS)


class TestEqExpr:
    @pytest.mark.parametrize(
        ("value", "column"),
        [
            pytest.param("active", "status", id="eq_string_literal"),
            pytest.param(2024, "year", id="eq_integer_literal"),
        ],
    )
    def test_eq_literal(self, value: object, column: str) -> None:
        node = col(column) == value
        assert _DIALECT.render(node) == {column: value}


class TestNeExpr:
    def test_ne(self) -> None:
        node = col("status") != "cancelled"
        assert _DIALECT.render(node) == {"status": {"$ne": "cancelled"}}


class TestComparisonExprs:
    def test_gt(self) -> None:
        assert _DIALECT.render(col("amount") > 100) == {"amount": {"$gt": 100}}

    def test_gte(self) -> None:
        assert _DIALECT.render(col("amount") >= 100) == {"amount": {"$gte": 100}}

    def test_lt(self) -> None:
        assert _DIALECT.render(col("amount") < 100) == {"amount": {"$lt": 100}}

    def test_lte(self) -> None:
        assert _DIALECT.render(col("amount") <= 100) == {"amount": {"$lte": 100}}


class TestInExpr:
    def test_in_tuple(self) -> None:
        node = col("status").isin(("active", "pending", "shipped"))
        result = _DIALECT.render(node)
        assert result == {"status": {"$in": ["active", "pending", "shipped"]}}

    def test_in_list(self) -> None:
        node = col("_id").isin(["id1", "id2"])
        assert _DIALECT.render(node) == {"_id": {"$in": ["id1", "id2"]}}


class TestAndExpr:
    def test_and_two_predicates(self) -> None:
        node = (col("status") == "active") & (col("year") == 2024)
        result = _DIALECT.render(node)
        assert result == {"$and": [{"status": "active"}, {"year": 2024}]}


class TestOrExpr:
    def test_or_two_predicates(self) -> None:
        node = (col("status") == "active") | (col("status") == "pending")
        result = _DIALECT.render(node)
        assert result == {"$or": [{"status": "active"}, {"status": "pending"}]}


class TestNotExpr:
    def test_not(self) -> None:
        node = ~(col("status") == "cancelled")
        result = _DIALECT.render(node)
        assert result == {"$nor": [{"status": "cancelled"}]}


class TestUnsupportedNodeRaises:
    def test_raw_string_raises(self) -> None:
        with pytest.raises(InvalidType, match="unsupported node type"):
            _DIALECT.render("not_a_node")  # type: ignore[arg-type]


class TestParamResolution:
    def test_eq_with_param(self) -> None:
        from loom.etl.declarative.expr import params as P

        node = col("status") == P.status
        result = MongoPredicateDialect(make(StatusYearParams, status="shipped")).render(node)
        assert result == {"status": "shipped"}

    def test_gte_with_param(self) -> None:
        from loom.etl.declarative.expr import params as P

        node = col("year") >= P.year
        result = MongoPredicateDialect(make(StatusYearParams, year=2023)).render(node)
        assert result == {"year": {"$gte": 2023}}
