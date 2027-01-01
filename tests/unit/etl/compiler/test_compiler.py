"""Tests for ETLCompiler static validation."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from loom.core.schema import SchemaMode
from loom.etl.compiler import (
    ETLCompilationError,
    ETLCompiler,
    ETLErrorCode,
    ParallelProcessGroup,
    ParallelStepGroup,
)
from loom.etl.declarative.source import FromTable, Sources
from loom.etl.declarative.target import IntoTable
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from loom.etl.testing import InMemoryCatalog
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.doubles import RunDateCountriesParams, RunDateIgnoredParams


class ExtractStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(orders=FromTable("raw.orders"))
    target = IntoTable("staging.orders").replace()

    def execute(self, params: RunDateCountriesParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class EnrichAStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(orders=FromTable("staging.orders"))
    target = IntoTable("staging.enriched_a").replace()

    def execute(self, params: RunDateCountriesParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class EnrichBStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(orders=FromTable("staging.orders"))
    target = IntoTable("staging.enriched_b").replace()

    def execute(self, params: RunDateCountriesParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class AggStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(
        enriched_a=FromTable("staging.enriched_a"),
        enriched_b=FromTable("staging.enriched_b"),
    )
    target = IntoTable("mart.summary").replace()

    def execute(self, params: RunDateCountriesParams, *, enriched_a: Any, enriched_b: Any) -> Any:  # type: ignore[override]
        return enriched_a


class NoSourceStep(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.calendar").replace()

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class UntypedStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(orders=FromTable("raw.x"))
    target = IntoTable("staging.x").replace()

    def execute(self, params, *, orders):  # type: ignore[override,no-untyped-def]
        return orders


class NoTarget(ETLStep[RunDateCountriesParams]):
    sources = Sources(orders=FromTable("raw.orders"))

    def execute(self, params: RunDateCountriesParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class MissingFrame(ETLStep[RunDateCountriesParams]):
    sources = Sources(
        orders=FromTable("raw.orders"),
        customers=FromTable("raw.customers"),
    )
    target = IntoTable("staging.x").replace()

    def execute(self, params: RunDateCountriesParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class ExtraFrame(ETLStep[RunDateCountriesParams]):
    sources = Sources(orders=FromTable("raw.orders"))
    target = IntoTable("staging.x").replace()

    def execute(self, params: RunDateCountriesParams, *, orders: Any, ghost: Any) -> Any:  # type: ignore[override]
        return orders


class ParamsOmittedStep(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.x").replace()

    def execute(self) -> Any:  # type: ignore[override]
        return None


class ExecuteNotCallableStep(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.x").replace()
    execute = None  # type: ignore[assignment]


class StringTarget(ETLStep[RunDateCountriesParams]):
    target = "staging.out"  # type: ignore[assignment]

    def execute(self, params: RunDateCountriesParams) -> Any:
        return None


class BareStep(ETLStep):  # type: ignore[type-arg]
    target = IntoTable("staging.x").replace()

    def execute(self, params: Any) -> Any:  # type: ignore[override]
        return None


class _UnresolvableReturnStep(ETLStep[RunDateCountriesParams]):
    """Step whose execute return annotation references an undefined name.

    With ``from __future__ import annotations``, annotations are stored as
    strings and evaluated lazily by ``get_type_hints``.  This step intentionally
    uses an undefined name so that ``get_type_hints`` raises ``NameError``,
    exercising the ``_detect_backend`` error-handling path.
    """

    target = IntoTable("staging.unresolvable").replace()

    def execute(self, params: RunDateCountriesParams) -> _UndefinedType:  # type: ignore[name-defined]  # noqa: F821
        return None  # type: ignore[return-value]


class StagingProcess(ETLProcess[RunDateCountriesParams]):
    steps = [ExtractStep, [EnrichAStep, EnrichBStep], AggStep]


class BadProcess(ETLProcess[RunDateCountriesParams]):
    steps = ["not_a_step"]


class DailyPipeline(ETLPipeline[RunDateCountriesParams]):
    processes = [StagingProcess]


class ParallelPipeline(ETLPipeline[RunDateCountriesParams]):
    processes = [[StagingProcess, StagingProcess]]


class BadPipeline(ETLPipeline[RunDateCountriesParams]):
    processes = ["not_a_process"]


class NarrowStep(ETLStep[RunDateIgnoredParams]):
    target = IntoTable("staging.narrow").replace()

    def execute(self, params: RunDateIgnoredParams) -> Any:  # type: ignore[override]
        return None


class NarrowProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [NarrowStep]


class WideProcess(ETLProcess[RunDateCountriesParams]):
    steps = [NarrowStep]


class WidePipeline(ETLPipeline[RunDateCountriesParams]):
    processes = [NarrowProcess]


class RegionParams(ETLParams):  # type: ignore[misc]
    region: str


class UnrelatedStep(ETLStep[RegionParams]):
    target = IntoTable("staging.unrelated").replace()

    def execute(self, params: RegionParams) -> Any:  # type: ignore[override]
        return None


class UnrelatedProcess(ETLProcess[RegionParams]):
    steps = [UnrelatedStep]


class MixedProcess(ETLProcess[RunDateCountriesParams]):
    steps = [UnrelatedStep]


class MixedPipeline(ETLPipeline[RunDateCountriesParams]):
    processes = [UnrelatedProcess]


class ParallelMixedProcess(ETLProcess[RunDateCountriesParams]):
    steps = [[NarrowStep, UnrelatedStep]]


class CreateStep(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.new").replace(schema_mode=SchemaMode.OVERWRITE)

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class AppendWarningStep(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.append_warn").append()

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class StagingNewConsumeStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(data=FromTable("staging.new"))
    target = IntoTable("mart.out").replace()

    def execute(self, params: RunDateCountriesParams, *, data: Any) -> Any:  # type: ignore[override]
        return data


class CreateThenConsumePipeline(ETLPipeline[RunDateCountriesParams]):
    class _Proc(ETLProcess[RunDateCountriesParams]):
        steps = [CreateStep, StagingNewConsumeStep]

    processes = [_Proc]


class InlineOrderStep(ETLStep[RunDateCountriesParams]):
    zeta = FromTable("raw.zeta")
    alpha = FromTable("raw.alpha")
    target = IntoTable("staging.x").replace()

    def execute(self, params: RunDateCountriesParams, *, zeta: Any, alpha: Any) -> Any:  # type: ignore[override]
        return zeta


class GroupedOrderStep(ETLStep[RunDateCountriesParams]):
    sources = Sources(zeta=FromTable("raw.zeta"), alpha=FromTable("raw.alpha"))
    target = IntoTable("staging.x").replace()

    def execute(self, params: RunDateCountriesParams, *, zeta: Any, alpha: Any) -> Any:  # type: ignore[override]
        return zeta


class InheritedSourcesStep(ExtractStep):
    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class MissingSourcePipeline(ETLPipeline[RunDateCountriesParams]):
    class _Proc(ETLProcess[RunDateCountriesParams]):
        steps = [StagingNewConsumeStep]

    processes = [_Proc]


class NonOverwriteStep(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.missing").replace()

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class NonOverwritePipeline(ETLPipeline[RunDateCountriesParams]):
    class _Proc(ETLProcess[RunDateCountriesParams]):
        steps = [NonOverwriteStep]

    processes = [_Proc]


class ParallelCreate(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.parallel_new").replace(schema_mode=SchemaMode.OVERWRITE)

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class ParallelConsume(ETLStep[RunDateCountriesParams]):
    sources = Sources(data=FromTable("staging.parallel_new"))
    target = IntoTable("mart.parallel_out").replace()

    def execute(self, params: RunDateCountriesParams, *, data: Any) -> Any:  # type: ignore[override]
        return data


class PipelineParallelCreateConsume(ETLPipeline[RunDateCountriesParams]):
    class _Proc(ETLProcess[RunDateCountriesParams]):
        steps = [[ParallelCreate, ParallelConsume]]

    processes = [_Proc]


class ParallelNewA(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.pa").replace(schema_mode=SchemaMode.OVERWRITE)

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class ParallelNewB(ETLStep[RunDateCountriesParams]):
    target = IntoTable("staging.pb").replace(schema_mode=SchemaMode.OVERWRITE)

    def execute(self, params: RunDateCountriesParams) -> Any:  # type: ignore[override]
        return None


class ConsumeAB(ETLStep[RunDateCountriesParams]):
    sources = Sources(a=FromTable("staging.pa"), b=FromTable("staging.pb"))
    target = IntoTable("mart.agg").replace()

    def execute(self, params: RunDateCountriesParams, *, a: Any, b: Any) -> Any:  # type: ignore[override]
        return a


class PipelineAfterParallelCreate(ETLPipeline[RunDateCountriesParams]):
    class _Proc(ETLProcess[RunDateCountriesParams]):
        steps = [[ParallelNewA, ParallelNewB], ConsumeAB]

    processes = [_Proc]


class TestCompileStep:
    @pytest.mark.parametrize(
        "step_type,expected_aliases,target_ref",
        [
            (ExtractStep, {"orders"}, "staging.orders"),
            (AggStep, {"enriched_a", "enriched_b"}, "mart.summary"),
            (NoSourceStep, set(), "staging.calendar"),
            (UntypedStep, {"orders"}, "staging.x"),
        ],
    )
    def test_compile_step_shape(
        self,
        step_type: type[ETLStep[RunDateCountriesParams]],
        expected_aliases: set[str],
        target_ref: str,
    ) -> None:
        plan = ETLCompiler().compile_step(step_type)
        assert plan.step_type is step_type
        assert plan.params_type is RunDateCountriesParams
        assert {binding.alias for binding in plan.source_bindings} == expected_aliases
        assert plan.target_binding.spec.table_ref is not None
        assert plan.target_binding.spec.table_ref.ref == target_ref

    @pytest.mark.parametrize("step_type", [InlineOrderStep, GroupedOrderStep])
    def test_source_bindings_keep_declaration_order(
        self, step_type: type[ETLStep[RunDateCountriesParams]]
    ) -> None:
        plan = ETLCompiler().compile_step(step_type)

        assert [binding.alias for binding in plan.source_bindings] == ["zeta", "alpha"]

    def test_subclass_does_not_bind_inherited_grouped_sources(self) -> None:
        plan = ETLCompiler().compile_step(InheritedSourcesStep)

        assert plan.source_bindings == ()

    def test_compile_step_is_cached(self) -> None:
        compiler = ETLCompiler()
        first = compiler.compile_step(ExtractStep)
        second = compiler.compile_step(ExtractStep)
        assert first is second

    def test_compile_step_emits_warning_for_append_target(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.etl.compiler"):
            ETLCompiler().compile_step(AppendWarningStep)
        [fields] = CapturedLog(caplog).named(ETLEvent.APPEND_TARGET_COMPILED)
        assert (fields[ETLKey.STEP], fields[ETLKey.TABLE]) == (
            "AppendWarningStep",
            "staging.append_warn",
        )

    def test_compile_step_cached_append_warning_is_logged_once(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        compiler = ETLCompiler()
        with caplog.at_level(logging.WARNING, logger="loom.etl.compiler"):
            compiler.compile_step(AppendWarningStep)
            compiler.compile_step(AppendWarningStep)

        assert CapturedLog(caplog).messages.count(ETLEvent.APPEND_TARGET_COMPILED) == 1

    @pytest.mark.parametrize(
        "step_type,error,code",
        [
            (NoTarget, "target.*required", ETLErrorCode.MISSING_TARGET),
            (MissingFrame, "customers", ETLErrorCode.MISSING_SOURCE_PARAMS),
            (ExtraFrame, "ghost", ETLErrorCode.EXTRA_SOURCE_PARAMS),
            (ParamsOmittedStep, "params", ETLErrorCode.INVALID_PARAMS_TYPE),
            (ExecuteNotCallableStep, "execute", ETLErrorCode.INVALID_PARAMS_TYPE),
            (BareStep, "missing generic parameter", ETLErrorCode.MISSING_GENERIC_PARAM),
            (StringTarget, "must be IntoTable", ETLErrorCode.INVALID_TARGET_TYPE),
        ],
    )
    def test_compile_step_errors(
        self,
        step_type: type[ETLStep[Any]],
        error: str,
        code: ETLErrorCode,
    ) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match=error) as exc_info:
            compiler.compile_step(step_type)

        assert exc_info.value.code is code


class TestCompileProcessAndPipeline:
    def test_compile_process_parallel_node(self) -> None:
        plan = ETLCompiler().compile_process(StagingProcess)
        assert plan.process_type is StagingProcess
        assert len(plan.nodes) == 3
        assert isinstance(plan.nodes[1], ParallelStepGroup)
        assert len(plan.nodes[1].plans) == 2

    def test_compile_process_invalid_item_raises(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="ETLStep subclass") as exc_info:
            compiler.compile_process(BadProcess)

        assert exc_info.value.code is ETLErrorCode.INVALID_STEP_ITEM

    @pytest.mark.parametrize(
        "pipeline_type,is_parallel",
        [
            (DailyPipeline, False),
            (ParallelPipeline, True),
        ],
    )
    def test_compile_pipeline_shapes(
        self,
        pipeline_type: type[ETLPipeline[RunDateCountriesParams]],
        is_parallel: bool,
    ) -> None:
        plan = ETLCompiler().compile(pipeline_type)
        assert plan.pipeline_type is pipeline_type
        assert plan.params_type is RunDateCountriesParams
        assert len(plan.nodes) == 1
        assert isinstance(plan.nodes[0], ParallelProcessGroup) is is_parallel

    def test_compile_pipeline_invalid_process_raises(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="ETLProcess subclass") as exc_info:
            compiler.compile(BadPipeline)

        assert exc_info.value.code is ETLErrorCode.INVALID_PROCESS_ITEM


class TestParamsCompatibility:
    @pytest.mark.parametrize(
        "process_type",
        [StagingProcess, WideProcess],
    )
    def test_process_params_compatible(
        self, process_type: type[ETLProcess[RunDateCountriesParams]]
    ) -> None:
        assert ETLCompiler().compile_process(process_type) is not None

    def test_pipeline_params_compatible(self) -> None:
        assert ETLCompiler().compile(WidePipeline) is not None

    @pytest.mark.parametrize(
        "process_type,error",
        [
            (MixedProcess, "region"),
            (MixedProcess, "UnrelatedStep"),
            (ParallelMixedProcess, "region"),
        ],
    )
    def test_process_params_incompatible(
        self,
        process_type: type[ETLProcess[RunDateCountriesParams]],
        error: str,
    ) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match=error):
            compiler.compile_process(process_type)

    def test_pipeline_params_incompatible(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="region") as exc_info:
            compiler.compile(MixedPipeline)

        assert exc_info.value.code is ETLErrorCode.MISSING_PARAMS_FIELDS


class TestCatalogValidation:
    @pytest.mark.parametrize(
        "pipeline_type,catalog_tables,error",
        [
            (
                CreateThenConsumePipeline,
                {"raw.orders": (), "mart.out": ()},
                None,
            ),
            (
                CreateThenConsumePipeline,
                {"mart.out": ()},
                None,
            ),
            (
                MissingSourcePipeline,
                {"mart.out": ()},
                "staging.new",
            ),
            (
                NonOverwritePipeline,
                {},
                "staging.missing",
            ),
            (
                PipelineParallelCreateConsume,
                {"mart.parallel_out": ()},
                "staging.parallel_new",
            ),
            (
                PipelineAfterParallelCreate,
                {"mart.agg": ()},
                None,
            ),
        ],
    )
    def test_catalog_validation_scenarios(
        self,
        pipeline_type: type[ETLPipeline[RunDateCountriesParams]],
        catalog_tables: dict[str, tuple[str, ...]],
        error: str | None,
    ) -> None:
        compiler = ETLCompiler(catalog=InMemoryCatalog(tables=catalog_tables))
        if error is None:
            compiler.compile(pipeline_type)
            return
        with pytest.raises(ETLCompilationError, match=error):
            compiler.compile(pipeline_type)


class TestDetectBackend:
    def test_unresolvable_annotation_compiles_without_error(self) -> None:
        # Backend is not tracked — unresolvable annotations are irrelevant.
        plan = ETLCompiler().compile_step(_UnresolvableReturnStep)
        assert plan.step_type is _UnresolvableReturnStep
