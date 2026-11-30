"""Tests for the shared Delta MERGE clauses and partition predicates."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import polars as pl
import pytest

from loom.etl.declarative.target import MergeSpec
from loom.etl.engines._merge import MergePlan
from loom.etl.engines._predicate import partition_predicate, sql_literal
from loom.etl.engines.polars import PolarsTargetWriter
from tests.unit.etl.doubles import UPSERT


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

    def test_a_partition_filter_without_combos_is_none(self, tmp_path: Path) -> None:
        assert PolarsTargetWriter(tmp_path)._partition_filter([], ("year",)) is None

    def test_a_partition_filter_matches_a_null_partition_by_nullness(self, tmp_path: Path) -> None:
        frame = pl.DataFrame({"year": [2024, 2024, None], "month": [None, 1, None]})
        combos: list[dict[str, object]] = [{"year": 2024, "month": None}]

        matches = PolarsTargetWriter(tmp_path)._partition_filter(combos, ("year", "month"))

        assert frame.filter(matches).rows() == [(2024, None)]


class TestMergePlan:
    @pytest.mark.parametrize(
        ("spec", "combos", "expected"),
        [
            pytest.param(UPSERT, [], "t.id = s.id", id="keys"),
            pytest.param(
                replace(UPSERT, declared_keys=("order_id", "line_id")),
                [],
                "t.order_id = s.order_id AND t.line_id = s.line_id",
                id="compound-keys",
            ),
            pytest.param(
                replace(UPSERT, partitions=("year",)),
                [],
                "t.id = s.id AND t.year IS NOT DISTINCT FROM s.year",
                id="partition-keys",
            ),
            pytest.param(
                replace(UPSERT, partitions=("year", "month")),
                [{"year": 2023, "month": 1}],
                "((t.year = 2023 AND t.month = 1)) AND (t.id = s.id AND "
                "t.year IS NOT DISTINCT FROM s.year AND t.month IS NOT DISTINCT FROM s.month)",
                id="partition-values-prune",
            ),
        ],
    )
    def test_the_predicate_matches_keys_and_partitions(
        self, spec: MergeSpec, combos: list[dict[str, object]], expected: str
    ) -> None:
        assert MergePlan.from_spec(spec, combos, ("id",)).predicate == expected

    def test_without_a_delete_flag_every_action_is_unconditional(self) -> None:
        spec = replace(UPSERT, partitions=("year",), never_update=("created_at",))

        plan = MergePlan.from_spec(spec, [{"year": 2024}], ("id", "year", "name", "created_at"))

        assert plan == MergePlan(
            predicate="((t.year = 2024)) AND (t.id = s.id AND t.year IS NOT DISTINCT FROM s.year)",
            update_set={"name": "s.name"},
            insert_values={
                "id": "s.id",
                "year": "s.year",
                "name": "s.name",
                "created_at": "s.created_at",
            },
        )

    def test_a_delete_flag_stays_out_of_the_maps_and_gates_every_action(self) -> None:
        spec = replace(UPSERT, delete_flag="_deleted")

        plan = MergePlan.from_spec(spec, [], ("id", "name", "_deleted"))

        assert plan == MergePlan(
            predicate="t.id = s.id",
            update_set={"name": "s.name"},
            insert_values={"id": "s.id", "name": "s.name"},
            matched_delete_predicate="coalesce(s._deleted, false)",
            matched_update_predicate="NOT coalesce(s._deleted, false)",
            not_matched_insert_predicate="NOT coalesce(s._deleted, false)",
        )
