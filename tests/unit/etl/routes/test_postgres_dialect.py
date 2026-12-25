"""Predicates as Postgres SQL with bound parameters."""

from __future__ import annotations

from datetime import date
from uuid import UUID

import pytest

from loom.core.expr.nodes import ExprNode
from loom.etl.declarative.expr._refs import col
from loom.etl.engines.polars.sources._postgres import PostgresPredicateDialect

_ID = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
_TYPES = {"name": "text", "id": "uuid", "mood": "mood", "day": "date", "fee": "money"}


class TestPostgresPredicateDialect:
    @pytest.mark.parametrize(
        ("predicate", "sql", "parameters"),
        [
            pytest.param(col("name") == "a", '"name" = $1', ["a"], id="text-equality"),
            pytest.param(col("name") > "a", '"name" COLLATE "C" > $1', ["a"], id="text-order"),
            pytest.param(col("mood") != "ok", '"mood"::text != $1', ["ok"], id="enum"),
            pytest.param(col("fee") == "1.50", '"fee"::numeric::text = $1', ["1.50"], id="money"),
            pytest.param(col("id") == UUID(_ID), '"id" = CAST($1 AS uuid)', [_ID], id="uuid"),
            pytest.param(
                col("day") < date(2024, 1, 1), '"day" < $1', [date(2024, 1, 1)], id="date"
            ),
            pytest.param(col("name") == None, '"name" = NULL', [], id="null"),  # noqa: E711
            pytest.param(
                col("name").isin(["a", None]), '"name" IN ($1)', ["a"], id="in-ignores-null"
            ),
            pytest.param(
                ~col("name").isin([]),
                'NOT (CASE WHEN "name" IS NOT NULL THEN FALSE END)',
                [],
                id="empty-in",
            ),
            pytest.param(
                (col("name") == "a") | ~(col("name") == "b") & (col("day") == None),  # noqa: E711
                '("name" = $1) OR ((NOT ("name" = $2)) AND ("day" = NULL))',
                ["a", "b"],
                id="boolean-tree",
            ),
        ],
    )
    def test_renders_the_predicate_binding_each_value(
        self, predicate: ExprNode, sql: str, parameters: list[object]
    ) -> None:
        dialect = PostgresPredicateDialect(object(), _TYPES)

        rendered = dialect.render(predicate)

        assert (rendered, dialect.parameters) == (sql, parameters)
