"""Unit tests for the processes, steps and names a compiled plan answers for."""

from __future__ import annotations

from typing import Any

import pytest

from loom.etl.compiler import (
    ETLCompiler,
    ParallelProcessGroup,
    ParallelStepGroup,
    PipelinePlan,
)
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline._pipeline import ETLPipeline, ETLProcess
from loom.etl.pipeline._step import ETLStep
from tests.unit.etl.doubles import (
    OrdersStagingAStep,
    OrdersStagingBStep,
    OrdersStagingCStep,
    RunDateIgnoredParams,
)


class StepD(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.d").replace()

    def execute(self, params: RunDateIgnoredParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class ProcWithParallelSteps(ETLProcess[RunDateIgnoredParams]):
    steps = [OrdersStagingAStep, [OrdersStagingBStep, OrdersStagingCStep]]


class ProcD(ETLProcess[RunDateIgnoredParams]):
    steps = [StepD]


class ProcCOnly(ETLProcess[RunDateIgnoredParams]):
    steps = [OrdersStagingCStep]


class PipelineMixed(ETLPipeline[RunDateIgnoredParams]):
    processes = [ProcWithParallelSteps, [ProcD, ProcCOnly]]


@pytest.fixture
def plan() -> PipelinePlan:
    return ETLCompiler().compile(PipelineMixed)


class TestPlanTraversal:
    def test_processes_flattens_parallel_groups_in_order(self, plan: PipelinePlan) -> None:
        first, group = plan.nodes
        assert isinstance(group, ParallelProcessGroup)

        assert plan.processes == (first, *group.plans)

    def test_process_steps_flattens_parallel_steps_in_order(self, plan: PipelinePlan) -> None:
        process = plan.processes[0]
        first, group = process.nodes
        assert isinstance(group, ParallelStepGroup)

        assert process.steps == (first, *group.plans)

    def test_pipeline_steps_repeats_a_step_listed_by_two_processes(
        self, plan: PipelinePlan
    ) -> None:
        mixed, only_d, only_c = plan.processes

        assert plan.steps == (*mixed.steps, *only_d.steps, *only_c.steps)
        assert [step.name for step in plan.steps].count("OrdersStagingCStep") == 2

    def test_stage_names_are_every_process_and_step(self, plan: PipelinePlan) -> None:
        assert plan.stage_names == {
            "ProcWithParallelSteps",
            "ProcD",
            "ProcCOnly",
            "OrdersStagingAStep",
            "OrdersStagingBStep",
            "OrdersStagingCStep",
            "StepD",
        }
