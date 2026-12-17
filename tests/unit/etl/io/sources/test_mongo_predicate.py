"""Tests for predicate_to_mongo."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.core.expr.nodes import LtExpr
from loom.etl.declarative.expr import col
from loom.etl.io.sources._mongo_predicate import predicate_to_mongo
from loom.testing import make

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@dataclass
class StatusYearParams:
    status: str = "active"
    year: int = 2024


NO_PARAMS: Any = None


# ---------------------------------------------------------------------------
# predicate_to_mongo — basic operators
# ---------------------------------------------------------------------------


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
        assert predicate_to_mongo(node, NO_PARAMS) == {column: value}


class TestNeExpr:
    def test_ne(self) -> None:
        node = col("status") != "cancelled"
        assert predicate_to_mongo(node, NO_PARAMS) == {"status": {"$ne": "cancelled"}}


class TestComparisonExprs:
    def test_literal_left_operand_raises(self) -> None:
        node = make(LtExpr, left=5, right=col("a"))

        with pytest.raises(InvalidType, match="expected column reference"):
            predicate_to_mongo(node, NO_PARAMS)

    def test_gt(self) -> None:
        assert predicate_to_mongo(col("amount") > 100, NO_PARAMS) == {"amount": {"$gt": 100}}

    def test_gte(self) -> None:
        assert predicate_to_mongo(col("amount") >= 100, NO_PARAMS) == {"amount": {"$gte": 100}}

    def test_lt(self) -> None:
        assert predicate_to_mongo(col("amount") < 100, NO_PARAMS) == {"amount": {"$lt": 100}}

    def test_lte(self) -> None:
        assert predicate_to_mongo(col("amount") <= 100, NO_PARAMS) == {"amount": {"$lte": 100}}


class TestInExpr:
    def test_in_tuple(self) -> None:
        node = col("status").isin(("active", "pending", "shipped"))
        result = predicate_to_mongo(node, NO_PARAMS)
        assert result == {"status": {"$in": ["active", "pending", "shipped"]}}

    def test_in_list(self) -> None:
        node = col("_id").isin(["id1", "id2"])
        assert predicate_to_mongo(node, NO_PARAMS) == {"_id": {"$in": ["id1", "id2"]}}


class TestAndExpr:
    def test_and_two_predicates(self) -> None:
        node = (col("status") == "active") & (col("year") == 2024)
        result = predicate_to_mongo(node, NO_PARAMS)
        assert result == {"$and": [{"status": "active"}, {"year": 2024}]}


class TestOrExpr:
    def test_or_two_predicates(self) -> None:
        node = (col("status") == "active") | (col("status") == "pending")
        result = predicate_to_mongo(node, NO_PARAMS)
        assert result == {"$or": [{"status": "active"}, {"status": "pending"}]}


class TestNotExpr:
    def test_not(self) -> None:
        node = ~(col("status") == "cancelled")
        result = predicate_to_mongo(node, NO_PARAMS)
        assert result == {"$nor": [{"status": "cancelled"}]}


class TestUnsupportedNodeRaises:
    def test_raw_string_raises(self) -> None:
        with pytest.raises(InvalidType, match="unsupported node type"):
            predicate_to_mongo("not_a_node", NO_PARAMS)


# ---------------------------------------------------------------------------
# predicate_to_mongo — param resolution
# ---------------------------------------------------------------------------


class TestParamResolution:
    def test_eq_with_param(self) -> None:
        from loom.etl.declarative.expr import params as P

        node = col("status") == P.status
        result = predicate_to_mongo(node, make(StatusYearParams, status="shipped"))
        assert result == {"status": "shipped"}

    def test_gte_with_param(self) -> None:
        from loom.etl.declarative.expr import params as P

        node = col("year") >= P.year
        result = predicate_to_mongo(node, make(StatusYearParams, year=2023))
        assert result == {"year": {"$gte": 2023}}
