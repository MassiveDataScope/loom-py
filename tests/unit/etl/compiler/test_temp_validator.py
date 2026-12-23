"""Unit tests for compiler._temp_validator — direct function coverage."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from loom.core.errors import InvalidUse
from loom.etl.compiler import ETLCompilationError, ETLCompiler, ETLErrorCode
from loom.etl.compiler._plan import PipelinePlan, StepPlan, TargetBinding
from loom.etl.compiler._validators_plan import WrittenTemps
from loom.etl.declarative.source import FromTable, FromTemp
from loom.etl.declarative.target import IntoTable, IntoTemp
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from loom.etl.temp import TempScope
from tests.unit.etl.doubles import RunDateETLParams


class OrdersTempProduceStep(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTemp("orders_temp")

    def execute(self, params: RunDateETLParams, *, orders: Any) -> Any:
        return orders


class OrdersTempConsumeStep(ETLStep[RunDateETLParams]):
    orders_temp = FromTemp("orders_temp")
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateETLParams, *, orders_temp: Any) -> Any:
        return orders_temp


class ValidProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempProduceStep, OrdersTempConsumeStep]


class ValidPipeline(ETLPipeline[RunDateETLParams]):
    processes = [ValidProc]


class TestValidTempFlow:
    @staticmethod
    def _rewired(plan: PipelinePlan, *steps: StepPlan) -> PipelinePlan:
        return replace(plan, nodes=(replace(plan.processes[0], nodes=steps),))

    def test_a_subclass_of_the_temp_target_counts_as_written(self) -> None:
        class AuditedTempSpec(TempSpec):
            """A temp target declared outside loom."""

        plan = ETLCompiler().compile(ValidPipeline)
        produce, consume = plan.steps
        audited = AuditedTempSpec(temp_name="orders_temp", temp_scope=TempScope.ATTEMPT)
        writer = replace(produce, target_binding=TargetBinding(audited))

        WrittenTemps().add_pipeline(self._rewired(plan, writer, consume))

    def test_several_steps_can_write_a_subclass_of_the_fan_in_target(self) -> None:
        class AuditedFanInSpec(TempFanInSpec):
            """A fan-in target declared outside loom."""

        plan = ETLCompiler().compile(ValidPipeline)
        produce, consume = plan.steps
        audited = AuditedFanInSpec(temp_name="orders_temp", temp_scope=TempScope.ATTEMPT)
        writer = replace(produce, target_binding=TargetBinding(audited))

        WrittenTemps().add_pipeline(
            self._rewired(plan, writer, replace(writer, step_type=ProduceStep2), consume)
        )


class ConsumeFirstProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempConsumeStep, OrdersTempProduceStep]


class ConsumeFirstPipeline(ETLPipeline[RunDateETLParams]):
    processes = [ConsumeFirstProc]


class TestForwardTempReference:
    def test_forward_temp_reference_raises(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="orders_temp") as exc_info:
            compiler.compile(ConsumeFirstPipeline)

        assert exc_info.value.code is ETLErrorCode.TEMP_NOT_PRODUCED


class OrphanConsumeProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempConsumeStep]


class OrphanConsumePipeline(ETLPipeline[RunDateETLParams]):
    processes = [OrphanConsumeProc]


class TestOrphanTempReference:
    def test_orphan_temp_reference_raises(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="orders_temp") as exc_info:
            compiler.compile(OrphanConsumePipeline)

        assert exc_info.value.code is ETLErrorCode.TEMP_NOT_PRODUCED
        assert isinstance(exc_info.value, InvalidUse)


class ProduceStep2(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTemp("orders_temp")  # same name, no is_fan_in=True

    def execute(self, params: RunDateETLParams, *, orders: Any) -> Any:
        return orders


class DuplicateStrictProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempProduceStep, ProduceStep2, OrdersTempConsumeStep]


class DuplicateStrictPipeline(ETLPipeline[RunDateETLParams]):
    processes = [DuplicateStrictProc]


class TestDuplicateStrictTemp:
    def test_duplicate_strict_temp_raises(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="already written") as exc_info:
            compiler.compile(DuplicateStrictPipeline)

        assert exc_info.value.code is ETLErrorCode.DUPLICATE_TEMP_NAME


class FanInFirstPart(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTemp("parts", is_fan_in=True)

    def execute(self, params: RunDateETLParams, *, orders: Any) -> Any:
        return orders


class FanInSecondPart(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTemp("parts", is_fan_in=True)  # same name, both is_fan_in=True

    def execute(self, params: RunDateETLParams, *, orders: Any) -> Any:
        return orders


class ConsumeParts(ETLStep[RunDateETLParams]):
    parts = FromTemp("parts")
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateETLParams, *, parts: Any) -> Any:
        return parts


class FanInProc(ETLProcess[RunDateETLParams]):
    steps = [FanInFirstPart, FanInSecondPart, ConsumeParts]


class MixedFanInStep(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTemp(
        "orders_temp", is_fan_in=True
    )  # mixes with OrdersTempProduceStep (is_fan_in=False)

    def execute(self, params: RunDateETLParams, *, orders: Any) -> Any:
        return orders


class MixedModeProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempProduceStep, MixedFanInStep, OrdersTempConsumeStep]


class MixedModePipeline(ETLPipeline[RunDateETLParams]):
    processes = [MixedModeProc]


class TestMixedFanInModes:
    def test_mixed_fan_in_modes_raises(self) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match="mixes is_fan_in") as exc_info:
            compiler.compile(MixedModePipeline)

        assert exc_info.value.code is ETLErrorCode.INVALID_TEMP_FAN_IN_MIX


class FanInRunKeyStep(MixedFanInStep):
    orders = FromTable("raw.orders")
    target = IntoTemp("orders_temp", is_fan_in=True, scope=TempScope.RUN_KEY)


class FanInAttemptProc(ETLProcess[RunDateETLParams]):
    steps = [MixedFanInStep]


class FanInRunKeyProc(ETLProcess[RunDateETLParams]):
    steps = [FanInRunKeyStep]


class TestMixedFanInScopes:
    @pytest.mark.parametrize(
        "writers",
        [
            pytest.param([FanInAttemptProc, FanInRunKeyProc], id="in-order"),
            pytest.param([[FanInAttemptProc, FanInRunKeyProc]], id="parallel"),
        ],
    )
    def test_the_writers_of_one_name_share_its_scope(self, writers: list[Any]) -> None:
        class MixedScopePipeline(ETLPipeline[RunDateETLParams]):
            processes = writers

        with pytest.raises(ETLCompilationError, match="ATTEMPT and RUN_KEY") as exc_info:
            ETLCompiler().compile(MixedScopePipeline)

        assert exc_info.value.code is ETLErrorCode.INVALID_TEMP_SCOPE_MIX

    def test_the_plan_names_the_fan_in_temps_that_need_a_run_key(self) -> None:
        class RunKeyPipeline(ETLPipeline[RunDateETLParams]):
            processes = [FanInRunKeyProc, FanInProc]

        assert ETLCompiler().compile(RunKeyPipeline).run_key_temp_names == {"orders_temp"}


class TestFanInWriterNames:
    @pytest.mark.parametrize("name", ["MixedFanInStep", "mixedFanInStep"], ids=["same", "case"])
    def test_two_writers_of_one_temp_need_different_names(self, name: str) -> None:
        class TwinProc(ETLProcess[RunDateETLParams]):
            steps = [type(name, (MixedFanInStep,), dict(vars(MixedFanInStep)))]

        class TwinPipeline(ETLPipeline[RunDateETLParams]):
            processes = [FanInAttemptProc, TwinProc]

        with pytest.raises(ETLCompilationError, match="orders_temp") as exc_info:
            ETLCompiler().compile(TwinPipeline)

        assert exc_info.value.code is ETLErrorCode.DUPLICATE_FAN_IN_WRITER


class FirstPartProc(ETLProcess[RunDateETLParams]):
    steps = [FanInFirstPart, MixedFanInStep]


class SecondPartProc(ETLProcess[RunDateETLParams]):
    steps = [FanInSecondPart]


class ConsumePartsProc(ETLProcess[RunDateETLParams]):
    steps = [ConsumeParts]


class EarlyAndLateProc(ETLProcess[RunDateETLParams]):
    steps = [FanInFirstPart, MixedFanInStep, [FanInSecondPart, ConsumeParts], ConsumeParts]


class TestFanInReaders:
    @pytest.mark.parametrize(
        "members",
        [
            pytest.param([EarlyAndLateProc], id="parallel-steps"),
            pytest.param(
                [FirstPartProc, [SecondPartProc, ConsumePartsProc], ConsumePartsProc],
                id="parallel-processes",
            ),
        ],
    )
    def test_a_reader_sees_the_writers_that_run_before_it(self, members: list[Any]) -> None:
        class EarlyAndLatePipeline(ETLPipeline[RunDateETLParams]):
            processes = members

        plan = ETLCompiler().compile(EarlyAndLatePipeline)

        assert [step.attempt_inputs for step in plan.steps if step.attempt_inputs] == [
            {("parts", "FanInFirstPart")},
            {("parts", "FanInFirstPart"), ("parts", "FanInSecondPart")},
        ]


class RelayStep(ETLStep[RunDateETLParams]):
    parts = FromTemp("parts")
    target = IntoTemp("orders_temp")

    def execute(self, params: RunDateETLParams, *, parts: Any) -> Any:
        return parts


class TestStepsLeft:
    @pytest.mark.parametrize(
        ("done", "left"),
        [
            pytest.param((), ("OrdersTempConsumeStep",), id="nothing-done"),
            pytest.param(
                ("FanInFirstPart", "RelayStep", "FanInSecondPart"),
                ("FanInFirstPart", "RelayStep", "OrdersTempConsumeStep"),
                id="only-the-writers-it-depends-on",
            ),
        ],
    )
    def test_a_later_attempt_repeats_the_writers_of_the_temps_it_lost(
        self, done: tuple[str, ...], left: tuple[str, ...]
    ) -> None:
        class RelayProc(ETLProcess[RunDateETLParams]):
            steps = [FanInFirstPart, [RelayStep, FanInSecondPart]]

        class RelayPipeline(ETLPipeline[RunDateETLParams]):
            processes = [RelayProc, OrphanConsumeProc]

        plan = ETLCompiler().compile(RelayPipeline)

        selected = plan.steps_left(done, ["OrphanConsumeProc"])

        assert selected == left
        assert tuple(step.name for step in plan.filtered(selected).steps) == left


class ConsumeProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempConsumeStep]


class ProduceProc(ETLProcess[RunDateETLParams]):
    steps = [OrdersTempProduceStep]


class ProduceAgainProc(ETLProcess[RunDateETLParams]):
    steps = [ProduceStep2]


class TestParallelProcesses:
    @pytest.mark.parametrize(
        ("sibling", "code"),
        [
            pytest.param(ConsumeProc, ETLErrorCode.TEMP_NOT_PRODUCED, id="reads-sibling"),
            pytest.param(ProduceAgainProc, ETLErrorCode.DUPLICATE_TEMP_NAME, id="same-name"),
            pytest.param(FanInAttemptProc, ETLErrorCode.INVALID_TEMP_FAN_IN_MIX, id="mixed-modes"),
        ],
    )
    def test_siblings_neither_share_nor_clash(
        self, sibling: type[ETLProcess[RunDateETLParams]], code: ETLErrorCode
    ) -> None:
        class SiblingsPipeline(ETLPipeline[RunDateETLParams]):
            processes = [[ProduceProc, sibling]]

        with pytest.raises(ETLCompilationError) as exc_info:
            ETLCompiler().compile(SiblingsPipeline)

        assert exc_info.value.code is code

    def test_a_later_process_reads_what_the_group_wrote(self) -> None:
        class GroupThenRead(ETLPipeline[RunDateETLParams]):
            processes = [[ProduceProc, FanInProc], ConsumeProc]

        assert len(ETLCompiler().compile(GroupThenRead).processes) == 3
