"""Tests for the SQL literals and partition predicates both writers share."""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidValue
from loom.etl.engines._predicate import partition_predicate, sql_literal


class TestSqlLiteral:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("hello", "'hello'"),
            ("it's", "'it''s'"),
            (True, "TRUE"),
            (False, "FALSE"),
            (42, "42"),
            (3.14, "3.14"),
            (None, "NULL"),
        ],
    )
    def test_a_value_renders_as_its_sql_literal(self, value: object, expected: str) -> None:
        assert sql_literal(value) == expected


class TestPartitionFiltering:
    @pytest.mark.parametrize(
        ("rows", "partitions", "alias", "expected"),
        [
            pytest.param([{"year": 2023}], ("year",), "t", "(t.year = 2023)", id="one-column"),
            pytest.param(
                [{"year": 2023, "month": 1}],
                ("year", "month"),
                "t",
                "(t.year = 2023 AND t.month = 1)",
                id="two-columns",
            ),
            pytest.param(
                [{"region": "eu-west"}], ("region",), "t", "(t.region = 'eu-west')", id="text"
            ),
            pytest.param(
                [{"year": 2024, "month": 1}],
                ("year", "month"),
                "",
                "(year = 2024 AND month = 1)",
                id="without-alias",
            ),
            pytest.param(
                [{"year": 2024, "month": None}],
                ("year", "month"),
                "t",
                "(t.year = 2024 AND t.month IS NULL)",
                id="null",
            ),
        ],
    )
    def test_a_partition_predicate_matches_every_partition_column(
        self,
        rows: list[dict[str, object]],
        partitions: tuple[str, ...],
        alias: str,
        expected: str,
    ) -> None:
        assert partition_predicate(rows, partitions, alias=alias) == expected

    def test_a_partition_predicate_matches_any_written_partition(self) -> None:
        rows: list[dict[str, object]] = [{"year": 2023, "month": 1}, {"year": 2024, "month": 3}]

        predicate = partition_predicate(rows, ("year", "month"), alias="t")

        assert predicate == "(t.year = 2023 AND t.month = 1) OR (t.year = 2024 AND t.month = 3)"

    @pytest.mark.parametrize(
        ("rows", "partitions"),
        [
            pytest.param([], ("year",), id="no-row"),
            pytest.param([{"year": 2024}], (), id="no-partition"),
        ],
    )
    def test_a_partition_predicate_refuses_to_match_nothing(
        self, rows: list[dict[str, object]], partitions: tuple[str, ...]
    ) -> None:
        with pytest.raises(InvalidValue, match="at least one row and one partition column"):
            partition_predicate(rows, partitions)
