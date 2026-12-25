"""Tests for SQL runtime helpers: resolve_sql, SqlPredicateDialect, and StepSQL."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import polars as pl
import pytest

from loom.core.errors import InvalidType
from loom.etl.compiler import ETLCompiler
from loom.etl.declarative.expr import col, params
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.source import FromTable, Sources
from loom.etl.declarative.target import IntoTable
from loom.etl.executor import ETLExecutor
from loom.etl.pipeline._sql import resolve_sql
from loom.etl.pipeline._step_sql import StepSQL
from tests.unit.etl.sql.doubles import SqlParams


class TestResolveSql:
    def test_resolve_sql_interpolates_nested_params_as_safe_literals(
        self, sql_run_params: SqlParams
    ) -> None:
        query = (
            "SELECT * FROM orders "
            "WHERE year = {{ params.run_date.year }} "
            "AND country IN ({{ params.countries.0 }})"
        )

        with pytest.raises(ValueError, match="invalid expression"):
            resolve_sql(query, sql_run_params)

        valid = (
            "SELECT * FROM orders "
            "WHERE year = {{ params.run_date.year }} "
            "AND active = {{ params.active }}"
        )
        assert (
            resolve_sql(valid, sql_run_params)
            == "SELECT * FROM orders WHERE year = 2024 AND active = TRUE"
        )

    @pytest.mark.parametrize(
        "sql,exc,match",
        [
            ("SELECT {{ config.env }}", ValueError, "only 'params.x.y'"),
            ("SELECT {{ params.run-date }}", ValueError, "invalid expression"),
            ("SELECT {{ params.missing }}", AttributeError, "missing"),
        ],
        ids=["wrong-root", "invalid-identifier", "missing-field"],
    )
    def test_resolve_sql_errors(
        self, sql_run_params: SqlParams, sql: str, exc: type[Exception], match: str
    ) -> None:
        with pytest.raises(exc, match=match):
            resolve_sql(sql, sql_run_params)


class TestSqlPredicateDialect:
    def test_supports_composition_and_param_resolution(self, sql_run_params: SqlParams) -> None:
        node = ((col("year") == params.run_date.year) & (col("active") == params.active)) | (
            col("country").isin(params.countries)
        )
        sql = SqlPredicateDialect(sql_run_params).render(node)
        assert sql == '(("year" = 2024) AND ("active" = TRUE)) OR ("country" IN (\'ES\', \'FR\'))'

    @pytest.mark.parametrize(
        "node,expected",
        [
            (col("amount") > 10, '"amount" > 10'),
            (col("amount") >= 10, '"amount" >= 10'),
            (col("amount") < 10, '"amount" < 10'),
            (col("amount") <= 10, '"amount" <= 10'),
            (col("status") != "deleted", "\"status\" != 'deleted'"),
            (
                col("updated_at") >= datetime(2026, 5, 25, 0, 0, tzinfo=UTC),
                "\"updated_at\" >= '2026-05-25T00:00:00+00:00'",
            ),
            (~(col("active") == True), 'NOT ("active" = TRUE)'),  # noqa: E712
        ],
        ids=["gt", "ge", "lt", "le", "ne", "datetime", "not"],
    )
    def test_binary_and_unary_forms(
        self, sql_run_params: SqlParams, node: Any, expected: str
    ) -> None:
        assert SqlPredicateDialect(sql_run_params).render(node) == expected

    def test_raises_on_unsupported_node(self, sql_run_params: SqlParams) -> None:
        dialect = SqlPredicateDialect(sql_run_params)
        node = object()

        with pytest.raises(TypeError, match="unsupported node type"):
            dialect.render(node)  # type: ignore[arg-type]


class _StaticStep(StepSQL[SqlParams, pl.LazyFrame]):
    sql = "SELECT id, amount FROM orders"


class _DynamicStep(StepSQL[SqlParams, pl.LazyFrame]):
    @staticmethod
    def sql(p: SqlParams) -> str:
        return f"SELECT id, {p.run_date.year} AS run_year FROM orders"


class TestStepSqlRender:
    def test_stepsql_renders_query_from_static_and_dynamic_sql(
        self, sql_run_params: SqlParams
    ) -> None:
        assert _StaticStep().render_sql(sql_run_params) == "SELECT id, amount FROM orders"
        assert (
            _DynamicStep().render_sql(sql_run_params) == "SELECT id, 2024 AS run_year FROM orders"
        )


class _ExecReader:
    def __init__(self, frame: Any, result: Any) -> None:
        self._frame = frame
        self._result = result
        self.captured_frames: dict[str, Any] | None = None
        self.captured_query: str | None = None

    def read(self, spec: Any, _params_instance: Any, /) -> Any:
        _ = spec
        return self._frame

    def execute_sql(self, frames: dict[str, Any], query: str, /) -> Any:
        self.captured_frames = frames
        self.captured_query = query
        return self._result


class _ExecWriter:
    def __init__(self) -> None:
        self.written: Any = None

    def write(
        self,
        frame: Any,
        spec: Any,
        params_instance: Any,
        /,
        *,
        streaming: bool = False,
        write_ctx: Any = None,
    ) -> None:
        _ = spec
        _ = params_instance
        _ = streaming
        _ = write_ctx
        self.written = frame


class _RouteStep(StepSQL[SqlParams, object]):
    sources = Sources(frame=FromTable("raw.frame"))
    target = IntoTable("staging.out").replace()
    sql = "SELECT 1 AS value"


class TestStepSqlExecution:
    def test_stepsql_executor_delegates_sql_to_reader(self, sql_run_params: SqlParams) -> None:
        plan = ETLCompiler().compile_step(_RouteStep)
        sentinel = object()
        source_frame = object()
        reader = _ExecReader(source_frame, sentinel)
        writer = _ExecWriter()

        ETLExecutor(reader, writer).run_step(plan, sql_run_params)

        assert reader.captured_query == "SELECT 1 AS value"
        assert reader.captured_frames == {"frame": source_frame}
        assert writer.written is sentinel

    @pytest.mark.parametrize(
        "body",
        [
            {"sql": staticmethod(lambda params: 7)},
            {"sql": "SELECT 1", "render_sql": lambda self, params: 7},
        ],
        ids=["sql", "render_sql"],
    )
    def test_a_query_that_is_not_text_never_reaches_the_reader(
        self, sql_run_params: SqlParams, body: dict[str, Any]
    ) -> None:
        plan = ETLCompiler().compile_step(type("_Numeric", (_RouteStep,), body))
        reader = _ExecReader(object(), object())
        executor = ETLExecutor(reader, _ExecWriter())

        with pytest.raises(InvalidType, match=r"_Numeric\.render_sql\(\) must return str"):
            executor.run_step(plan, sql_run_params)

        assert reader.captured_query is None

    def test_base_stepsql_execute_raises_not_implemented(self, sql_run_params: SqlParams) -> None:
        step_sql = StepSQL()
        with pytest.raises(
            NotImplementedError, match="executed by ETLExecutor via SQLExecutor.execute_sql"
        ):
            step_sql.execute(sql_run_params)  # type: ignore[misc]
