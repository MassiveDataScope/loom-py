"""Tests for the shared Delta MERGE clauses."""

from __future__ import annotations

from dataclasses import replace

import pytest

from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.target import MergeSpec
from loom.etl.engines._merge import MergePlan
from tests.unit.etl.doubles import UPSERT


class TestMergePlan:
    @pytest.mark.parametrize(
        ("spec", "combos", "expected"),
        [
            pytest.param(UPSERT, [], 't."id" = s."id"', id="keys"),
            pytest.param(
                replace(UPSERT, declared_keys=("order_id", "line_id")),
                [],
                't."order_id" = s."order_id" AND t."line_id" = s."line_id"',
                id="compound-keys",
            ),
            pytest.param(
                replace(UPSERT, partitions=("year",)),
                [],
                't."id" = s."id" AND t."year" IS NOT DISTINCT FROM s."year"',
                id="partition-keys",
            ),
            pytest.param(
                replace(UPSERT, partitions=("year", "month")),
                [{"year": 2023, "month": 1}],
                '((t."year" = 2023 AND t."month" = 1)) AND (t."id" = s."id" AND '
                't."year" IS NOT DISTINCT FROM s."year" AND '
                't."month" IS NOT DISTINCT FROM s."month")',
                id="partition-values-prune",
            ),
        ],
    )
    def test_the_predicate_matches_keys_and_partitions(
        self, spec: MergeSpec, combos: list[dict[str, object]], expected: str
    ) -> None:
        assert MergePlan.from_spec(spec, combos, ("id",), SqlPredicateDialect).predicate == expected

    def test_without_a_delete_flag_every_action_is_unconditional(self) -> None:
        spec = replace(UPSERT, partitions=("year",), never_update=("created_at",))

        plan = MergePlan.from_spec(
            spec, [{"year": 2024}], ("id", "year", "name", "created_at"), SqlPredicateDialect
        )

        assert plan == MergePlan(
            predicate=(
                '((t."year" = 2024)) AND '
                '(t."id" = s."id" AND t."year" IS NOT DISTINCT FROM s."year")'
            ),
            update_set={'"name"': 's."name"'},
            insert_values={
                '"id"': 's."id"',
                '"year"': 's."year"',
                '"name"': 's."name"',
                '"created_at"': 's."created_at"',
            },
        )

    def test_a_delete_flag_stays_out_of_the_maps_and_gates_every_action(self) -> None:
        spec = replace(UPSERT, delete_flag="_deleted")

        plan = MergePlan.from_spec(spec, [], ("id", "name", "_deleted"), SqlPredicateDialect)

        assert plan == MergePlan(
            predicate='t."id" = s."id"',
            update_set={'"name"': 's."name"'},
            insert_values={'"id"': 's."id"', '"name"': 's."name"'},
            matched_delete_predicate='coalesce(s."_deleted", false)',
            matched_update_predicate='NOT coalesce(s."_deleted", false)',
            not_matched_insert_predicate='NOT coalesce(s."_deleted", false)',
        )
