"""Tests for the SQL literals and partition predicates both writers share."""

from __future__ import annotations

from datetime import date

import pytest

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import ExprNode
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.engines.spark._predicate import SparkPredicateDialect


class TestSqlLiteral:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("hello", "'hello'"),
            ("it's", "'it''s'"),
            ("a\\b", "'a\\b'"),
            (True, "TRUE"),
            (False, "FALSE"),
            (42, "42"),
            (3.14, "3.14"),
            (None, "NULL"),
        ],
        ids=["string", "apostrophe", "backslash", "true", "false", "integer", "float", "null"],
    )
    def test_a_value_renders_as_its_sql_literal(self, value: object, expected: str) -> None:
        assert SqlPredicateDialect.literal(value) == expected

    @pytest.mark.parametrize(
        ("value", "expected"),
        [("it's", r"'it\'s'"), ("a\\b", r"'a\\b'"), ("${x}", r"'$\{x}'"), (None, "NULL")],
        ids=["apostrophe", "backslash", "variable", "null"],
    )
    def test_a_value_renders_as_its_spark_literal(self, value: object, expected: str) -> None:
        assert SparkPredicateDialect.literal(value) == expected


class TestPartitionFiltering:
    @pytest.mark.parametrize(
        ("rows", "partitions", "alias", "expected"),
        [
            pytest.param([{"year": 2023}], ("year",), "t", '(t."year" = 2023)', id="one-column"),
            pytest.param(
                [{"year": 2023, "month": 1}],
                ("year", "month"),
                "t",
                '(t."year" = 2023 AND t."month" = 1)',
                id="two-columns",
            ),
            pytest.param(
                [{"region": "eu-west"}], ("region",), "t", "(t.\"region\" = 'eu-west')", id="text"
            ),
            pytest.param(
                [{"year": 2024, "month": 1}],
                ("year", "month"),
                "",
                '("year" = 2024 AND "month" = 1)',
                id="without-alias",
            ),
            pytest.param(
                [{"year": 2024, "month": None}],
                ("year", "month"),
                "t",
                '(t."year" = 2024 AND t."month" IS NULL)',
                id="null",
            ),
        ],
    )
    def test_matching_rows_matches_every_partition_column(
        self,
        rows: list[dict[str, object]],
        partitions: tuple[str, ...],
        alias: str,
        expected: str,
    ) -> None:
        assert SqlPredicateDialect.matching_rows(rows, partitions, alias=alias) == expected

    def test_matching_rows_matches_any_written_partition(self) -> None:
        rows: list[dict[str, object]] = [{"year": 2023, "month": 1}, {"year": 2024, "month": 3}]

        predicate = SqlPredicateDialect.matching_rows(rows, ("year", "month"), alias="t")

        assert (
            predicate
            == '(t."year" = 2023 AND t."month" = 1) OR (t."year" = 2024 AND t."month" = 3)'
        )

    @pytest.mark.parametrize(
        ("rows", "partitions"),
        [
            pytest.param([], ("year",), id="no-row"),
            pytest.param([{"year": 2024}], (), id="no-partition"),
        ],
    )
    def test_matching_rows_refuses_to_match_nothing(
        self, rows: list[dict[str, object]], partitions: tuple[str, ...]
    ) -> None:
        with pytest.raises(
            InvalidValue, match=r"^matching_rows: needs at least one row and one column\.$"
        ):
            SqlPredicateDialect.matching_rows(rows, partitions)


class TestSqlInPredicate:
    @pytest.mark.parametrize(
        ("node", "expected"),
        [
            pytest.param(
                col("name").isin(["it's", "eu"]),
                "\"name\" IN ('it''s', 'eu')",
                id="text-with-quote",
            ),
            pytest.param(
                col("year").isin([2023, 2024]),
                '"year" IN (2023, 2024)',
                id="ints",
            ),
            pytest.param(
                col("day").isin([date(2024, 1, 15)]),
                "\"day\" IN ('2024-01-15')",
                id="date",
            ),
        ],
    )
    def test_an_in_predicate_renders_each_value_as_its_sql_literal(
        self, node: ExprNode, expected: str
    ) -> None:
        assert SqlPredicateDialect(None).render(node) == expected


class TestSqlIdentifier:
    @pytest.mark.parametrize(
        ("dialect", "name", "expected"),
        [
            pytest.param(SqlPredicateDialect, "1", '"1" = 1', id="digit"),
            pytest.param(SqlPredicateDialect, 'q"`x', '"q""`x" = 1', id="quote"),
            pytest.param(SqlPredicateDialect, "a.b", '"a"."b" = 1', id="field-path"),
            pytest.param(SparkPredicateDialect, "1", "`1` = 1", id="spark-digit"),
            pytest.param(SparkPredicateDialect, 'q"`x', '`q"``x` = 1', id="spark-backtick"),
            pytest.param(SparkPredicateDialect, "a.b", "`a`.`b` = 1", id="spark-field-path"),
        ],
    )
    def test_a_column_is_quoted_by_the_dialect(
        self, dialect: type[SqlPredicateDialect], name: str, expected: str
    ) -> None:
        assert dialect(None).render(col(name) == 1) == expected
