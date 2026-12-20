"""Regression cases for the public ETL compiler validation path."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.core.expr.nodes import BetweenExpr
from loom.etl.compiler import ETLCompilationError, ETLCompiler, ETLErrorCode
from loom.etl.declarative import Format
from loom.etl.declarative.expr import col, params
from loom.etl.declarative.source import FromDynamoDB, FromMongo, FromTable
from loom.etl.declarative.target import IntoFile, IntoTemp
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from loom.testing import make

_UNKNOWN_PREDICATE_PARAM = r"params expression references unknown field 'typo'"


class Params(ETLParams):
    run_date: date


class StrictA(ETLStep[Params]):
    source = FromTable("raw.orders")
    target = IntoTemp("shared")

    def execute(self, params: Params, *, source: Any) -> Any:
        return source


class StrictB(ETLStep[Params]):
    source = FromTable("raw.orders")
    target = IntoTemp("shared")

    def execute(self, params: Params, *, source: Any) -> Any:
        return source


class AppendA(ETLStep[Params]):
    source = FromTable("raw.orders")
    target = IntoTemp("shared", is_fan_in=True)

    def execute(self, params: Params, *, source: Any) -> Any:
        return source


class AppendB(ETLStep[Params]):
    source = FromTable("raw.orders")
    target = IntoTemp("shared", is_fan_in=True)

    def execute(self, params: Params, *, source: Any) -> Any:
        return source


class StrictProcA(ETLProcess[Params]):
    steps = [StrictA]


class StrictProcB(ETLProcess[Params]):
    steps = [StrictB]


class AppendProcA(ETLProcess[Params]):
    steps = [AppendA]


class AppendProcB(ETLProcess[Params]):
    steps = [AppendB]


class NestedProcesses(ETLPipeline[Params]):
    processes = [[[StrictProcA]]]


class NestedStepsProc(ETLProcess[Params]):
    steps = [[[StrictA]]]


class NestedSteps(ETLPipeline[Params]):
    processes = [NestedStepsProc]


class ParallelStrict(ETLPipeline[Params]):
    processes = [[StrictProcA, StrictProcB]]


class ParallelFanIn(ETLPipeline[Params]):
    processes = [[AppendProcA, AppendProcB]]


class ParallelFanInStepsProc(ETLProcess[Params]):
    steps = [[AppendA, AppendB]]


class ParallelFanInSteps(ETLPipeline[Params]):
    processes = [ParallelFanInStepsProc]


class ParallelMixed(ETLPipeline[Params]):
    processes = [[StrictProcA, AppendProcB]]


class PriorThenParallelStepsProc(ETLProcess[Params]):
    steps = [StrictA, [StrictB]]


class PriorThenParallelSteps(ETLPipeline[Params]):
    processes = [PriorThenParallelStepsProc]


class InvalidFileTemplate(ETLStep[Params]):
    target = IntoFile("s3://exports/{unknown}.csv", format=Format.CSV)

    def execute(self, params: Params) -> Any:
        return None


class TestValidationRegressions:
    @pytest.mark.parametrize(
        ("declaration", "error", "message"),
        [
            pytest.param(
                FromMongo("orders").where(col("day") == params.typo),
                ETLCompilationError,
                _UNKNOWN_PREDICATE_PARAM,
                id="mongo-filter",
            ),
            pytest.param(
                FromDynamoDB("orders").where(col("day") == params.typo),
                ETLCompilationError,
                _UNKNOWN_PREDICATE_PARAM,
                id="dynamodb-filter",
            ),
            pytest.param(
                FromTable("raw.orders").where(col("day").isin([params.run_date, params.typo])),
                ETLCompilationError,
                _UNKNOWN_PREDICATE_PARAM,
                id="isin-list",
            ),
            pytest.param(
                FromTable("raw.orders").where(col("day").isin({params.typo})),
                ETLCompilationError,
                _UNKNOWN_PREDICATE_PARAM,
                id="isin-set",
            ),
            pytest.param(
                FromTable("raw.orders").where(col("day") == (col("month") == params.typo)),
                InvalidType,
                r"^predicate: the right side of a comparison must be a value or params\.x",
                id="expression-on-the-right",
            ),
            pytest.param(
                FromTable("raw.orders").where(make(BetweenExpr, ref=col("day"), low=1, high=2)),
                InvalidType,
                r"^predicate: unsupported node type .*BetweenExpr",
                id="unsupported-node",
            ),
        ],
    )
    def test_invalid_where_is_rejected_at_compile_time(
        self,
        declaration: FromTable | FromMongo | FromDynamoDB,
        error: type[Exception],
        message: str,
    ) -> None:
        class FilteredStep(ETLStep[Params]):
            source = declaration
            target = IntoTemp("filtered")

            def execute(self, params: Params, *, source: Any) -> Any:
                return source

        with pytest.raises(error, match=message):
            ETLCompiler().compile_step(FilteredStep)

    @pytest.mark.parametrize(
        ("pipeline", "code"),
        [
            (NestedProcesses, ETLErrorCode.INVALID_PROCESS_ITEM),
            (NestedSteps, ETLErrorCode.INVALID_STEP_ITEM),
            (ParallelStrict, ETLErrorCode.DUPLICATE_TEMP_NAME),
            (ParallelMixed, ETLErrorCode.INVALID_TEMP_FAN_IN_MIX),
            (PriorThenParallelSteps, ETLErrorCode.DUPLICATE_TEMP_NAME),
        ],
    )
    def test_invalid_parallel_declarations_raise_typed_errors(
        self, pipeline: type[ETLPipeline[Params]], code: ETLErrorCode
    ) -> None:
        with pytest.raises(ETLCompilationError) as exc_info:
            ETLCompiler().compile(pipeline)
        assert exc_info.value.code is code

    @pytest.mark.parametrize("pipeline", [ParallelFanIn, ParallelFanInSteps])
    def test_parallel_fan_in_remains_valid(self, pipeline: type[ETLPipeline[Params]]) -> None:
        ETLCompiler().compile(pipeline)

    def test_file_template_is_checked_by_compiler(self) -> None:
        with pytest.raises(ETLCompilationError) as exc_info:
            ETLCompiler().compile_step(InvalidFileTemplate)
        assert exc_info.value.code is ETLErrorCode.UNKNOWN_TEMPLATE_FIELD
