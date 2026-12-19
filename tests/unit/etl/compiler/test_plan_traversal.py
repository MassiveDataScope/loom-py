"""Unit tests for compiler._plan traversal and map helpers."""

from __future__ import annotations

from typing import Any

import pytest

from loom.etl.compiler import (
    ETLCompiler,
    ParallelProcessGroup,
    ParallelStepGroup,
    PipelinePlan,
    ProcessPlan,
    StepPlan,
)
from loom.etl.compiler._filter import _map_pipeline_nodes, _map_process_nodes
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

    def test_map_process_nodes_filters_and_collapses_single_step_group(
        self, plan: PipelinePlan
    ) -> None:
        proc0 = plan.nodes[0]
        assert isinstance(proc0, ProcessPlan)

        mapped = _map_process_nodes(
            proc0.nodes,
            lambda step: step if step.name in {"OrdersStagingCStep"} else None,
        )

        assert len(mapped) == 1
        assert isinstance(mapped[0], StepPlan)
        assert mapped[0].step_type is OrdersStagingCStep

    def test_map_process_nodes_keeps_parallel_group_when_multiple_steps_survive(
        self, plan: PipelinePlan
    ) -> None:
        proc0 = plan.nodes[0]
        assert isinstance(proc0, ProcessPlan)

        mapped = _map_process_nodes(
            proc0.nodes,
            lambda step: (
                step if step.name in {"OrdersStagingBStep", "OrdersStagingCStep"} else None
            ),
        )

        assert len(mapped) == 1
        assert isinstance(mapped[0], ParallelStepGroup)
        assert tuple(step.name for step in mapped[0].plans) == (
            "OrdersStagingBStep",
            "OrdersStagingCStep",
        )

    def test_map_pipeline_nodes_filters_and_collapses_single_process_group(
        self, plan: PipelinePlan
    ) -> None:
        mapped = _map_pipeline_nodes(
            plan.nodes,
            lambda proc: proc if proc.name == "ProcCOnly" else None,
        )

        assert len(mapped) == 1
        assert isinstance(mapped[0], ProcessPlan)
        assert mapped[0].process_type is ProcCOnly

    def test_map_pipeline_nodes_keeps_parallel_group_when_multiple_processes_survive(
        self, plan: PipelinePlan
    ) -> None:
        mapped = _map_pipeline_nodes(
            plan.nodes,
            lambda proc: proc if proc.name in {"ProcD", "ProcCOnly"} else None,
        )

        assert len(mapped) == 1
        assert isinstance(mapped[0], ParallelProcessGroup)
        assert tuple(proc.name for proc in mapped[0].plans) == (
            "ProcD",
            "ProcCOnly",
        )
