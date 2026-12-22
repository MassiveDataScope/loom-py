"""Unit tests for compiler._catalog_validator — direct function coverage."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast

import pytest

from loom.core.schema import SchemaMode
from loom.etl.compiler import (
    ETLCompilationError,
    ETLCompiler,
    ETLErrorCode,
)
from loom.etl.compiler._plan import PipelinePlan, TargetBinding
from loom.etl.compiler._validators_plan import CatalogTables
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from loom.etl.testing import InMemoryCatalog
from tests.unit.etl.doubles import RunDateIgnoredParams


class ReplaceStepA(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateIgnoredParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class OverwriteStepA(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.out").replace(schema_mode=SchemaMode.OVERWRITE)

    def execute(self, params: RunDateIgnoredParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class StagingSummaryStep(ETLStep[RunDateIgnoredParams]):
    staging = FromTable("staging.out")
    target = IntoTable("mart.summary").replace()

    def execute(self, params: RunDateIgnoredParams, *, staging: Any) -> Any:  # type: ignore[override]
        return staging


class ReplaceProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [ReplaceStepA, StagingSummaryStep]


class OverwriteProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [OverwriteStepA, StagingSummaryStep]


class OverwriteOnlyProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [OverwriteStepA]


class SummaryProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [StagingSummaryStep]


class ParallelCreateConsumePipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [[OverwriteOnlyProcess, SummaryProcess]]


class ParallelCreateThenConsumePipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [[OverwriteOnlyProcess], SummaryProcess]


class ReplacePipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [ReplaceProcess]


class OverwritePipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [OverwriteProcess]


@pytest.fixture
def custom_target_plan() -> Callable[[SchemaMode], PipelinePlan]:
    """Plan whose first step writes ``staging.out`` through a target declared outside loom."""

    def build(schema_mode: SchemaMode) -> PipelinePlan:
        plan = ETLCompiler().compile(OverwritePipeline)
        process = plan.processes[0]
        target = SimpleNamespace(
            table_ref=SimpleNamespace(ref="staging.out"), schema_mode=schema_mode
        )
        first = replace(process.steps[0], target_binding=TargetBinding(cast(Any, target)))
        return replace(plan, nodes=(replace(process, nodes=(first, *process.steps[1:])),))

    return build


class TestValidatePlanCatalogValid:
    def test_valid_catalog_passes(self) -> None:
        catalog = InMemoryCatalog({"raw.orders": (), "staging.out": (), "mart.summary": ()})
        CatalogTables(catalog).add_pipeline(ETLCompiler().compile(ReplacePipeline))

    def test_overwrite_target_creates_for_next_step(self) -> None:
        catalog = InMemoryCatalog({"raw.orders": (), "mart.summary": ()})
        CatalogTables(catalog).add_pipeline(ETLCompiler().compile(OverwritePipeline))

    def test_a_process_reads_what_an_earlier_parallel_group_created(self) -> None:
        plan = ETLCompiler().compile(ParallelCreateThenConsumePipeline)

        CatalogTables(InMemoryCatalog({"raw.orders": (), "mart.summary": ()})).add_pipeline(plan)

    def test_a_target_without_a_table_is_not_checked(self) -> None:
        target = cast(Any, SimpleNamespace(table_ref=None, schema_mode=SchemaMode.STRICT))
        step = replace(
            ETLCompiler().compile(ReplacePipeline).steps[0], target_binding=TargetBinding(target)
        )

        CatalogTables(InMemoryCatalog({"raw.orders": ()})).add_step(step)

    def test_a_custom_target_creates_its_table_for_the_next_step(
        self, custom_target_plan: Callable[[SchemaMode], PipelinePlan]
    ) -> None:
        plan = custom_target_plan(SchemaMode.OVERWRITE)

        CatalogTables(InMemoryCatalog({"raw.orders": (), "mart.summary": ()})).add_pipeline(plan)


class TestValidatePlanCatalogErrors:
    def test_a_custom_target_needs_its_table(
        self, custom_target_plan: Callable[[SchemaMode], PipelinePlan]
    ) -> None:
        plan = custom_target_plan(SchemaMode.STRICT)
        catalog_tables = CatalogTables(InMemoryCatalog({"raw.orders": (), "mart.summary": ()}))

        with pytest.raises(ETLCompilationError, match="staging.out") as exc_info:
            catalog_tables.add_pipeline(plan)

        assert exc_info.value.code is ETLErrorCode.UNKNOWN_TARGET_TABLE

    def test_missing_source_raises(self) -> None:
        catalog = InMemoryCatalog({"staging.out": (), "mart.summary": ()})
        plan = ETLCompiler().compile(ReplacePipeline)
        catalog_tables = CatalogTables(catalog)

        with pytest.raises(ETLCompilationError, match="raw.orders") as exc_info:
            catalog_tables.add_pipeline(plan)

        assert exc_info.value.code is ETLErrorCode.UNKNOWN_SOURCE_TABLE

    def test_missing_non_overwrite_target_raises(self) -> None:
        catalog = InMemoryCatalog({"raw.orders": (), "mart.summary": ()})
        plan = ETLCompiler().compile(ReplacePipeline)
        catalog_tables = CatalogTables(catalog)

        with pytest.raises(ETLCompilationError, match="staging.out") as exc_info:
            catalog_tables.add_pipeline(plan)

        assert exc_info.value.code is ETLErrorCode.UNKNOWN_TARGET_TABLE

    def test_a_process_cannot_read_what_a_parallel_sibling_creates(self) -> None:
        catalog = InMemoryCatalog({"raw.orders": (), "mart.summary": ()})
        plan = ETLCompiler().compile(ParallelCreateConsumePipeline)
        catalog_tables = CatalogTables(catalog)

        with pytest.raises(ETLCompilationError, match="staging.out") as exc_info:
            catalog_tables.add_pipeline(plan)

        assert exc_info.value.code is ETLErrorCode.UNKNOWN_SOURCE_TABLE

    def test_error_message_includes_table_name(self) -> None:
        catalog = InMemoryCatalog({"staging.out": (), "mart.summary": ()})
        plan = ETLCompiler().compile(ReplacePipeline)
        catalog_tables = CatalogTables(catalog)

        with pytest.raises(ETLCompilationError) as exc_info:
            catalog_tables.add_pipeline(plan)
        message = str(exc_info.value)
        assert "source 'orders'" in message
        assert "raw.orders" in message
