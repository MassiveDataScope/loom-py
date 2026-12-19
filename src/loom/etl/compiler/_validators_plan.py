"""Plan-level compile-time validators (catalog and temp checks)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from loom.core.schema import SchemaMode
from loom.etl.compiler._errors import ETLCompilationError, ETLErrorCode
from loom.etl.compiler._plan import (
    ParallelProcessGroup,
    ParallelStepGroup,
    PipelinePlan,
    ProcessPlan,
    StepPlan,
)
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source._specs import TableSourceSpec, TempSourceSpec
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.ports.contracts import TableDiscovery


@dataclass(frozen=True)
class _CatalogTables:
    """Tables a point of the plan can use: the catalog's and those created before it.

    Members of a parallel group all start from the same tables, so none sees what a
    sibling creates; the nodes after the group see what every member created.
    """

    catalog: TableDiscovery
    created: frozenset[str] = frozenset()

    def after_pipeline(self, plan: PipelinePlan) -> _CatalogTables:
        tables = self
        for node in plan.nodes:
            processes = node.plans if isinstance(node, ParallelProcessGroup) else (node,)
            tables = tables._joined([tables.after_process(process) for process in processes])
        return tables

    def after_process(self, plan: ProcessPlan) -> _CatalogTables:
        tables = self
        for node in plan.nodes:
            steps = node.plans if isinstance(node, ParallelStepGroup) else (node,)
            tables = tables._joined([tables.after_step(step) for step in steps])
        return tables

    def after_step(self, step: StepPlan) -> _CatalogTables:
        for binding in step.source_bindings:
            source = binding.spec
            if isinstance(source, TableSourceSpec) and not self._has(source.table_ref):
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.UNKNOWN_SOURCE_TABLE.issue(
                        component=step.step_type,
                        alias=binding.alias,
                        table_ref=source.table_ref.ref,
                    )
                )
        target = step.target_binding.spec
        table = getattr(target, "table_ref", None)
        schema_mode = getattr(target, "schema_mode", None)
        if not isinstance(table, TableRef) or schema_mode is None:
            return self
        if schema_mode == SchemaMode.OVERWRITE:
            return _CatalogTables(self.catalog, self.created | {table.ref})
        if not self._has(table):
            raise ETLCompilationError.from_issue(
                ETLErrorCode.UNKNOWN_TARGET_TABLE.issue(
                    component=step.step_type, table_ref=table.ref
                )
            )
        return self

    def _has(self, table: TableRef) -> bool:
        return table.ref in self.created or self.catalog.exists(table)

    def _joined(self, branches: Iterable[_CatalogTables]) -> _CatalogTables:
        created = self.created.union(*(branch.created for branch in branches))
        return _CatalogTables(self.catalog, created)


@dataclass(frozen=True)
class _WrittenTemps:
    """Temporaries written before a point of the plan, each with whether it is fan-in.

    Members of a parallel group cannot read each other's temporaries, but their names
    still must not clash.
    """

    fan_in_by_name: Mapping[str, bool] = field(default_factory=dict)

    def after_pipeline(self, plan: PipelinePlan) -> _WrittenTemps:
        temps = self
        for node in plan.nodes:
            processes = node.plans if isinstance(node, ParallelProcessGroup) else (node,)
            before = temps
            for process in processes:
                temps = temps._joined(before, before.after_process(process), process.process_type)
        return temps

    def after_process(self, plan: ProcessPlan) -> _WrittenTemps:
        temps = self
        for node in plan.nodes:
            steps = node.plans if isinstance(node, ParallelStepGroup) else (node,)
            before = temps
            for step in steps:
                temps = temps._joined(before, before.after_step(step), step.step_type)
        return temps

    def after_step(self, step: StepPlan) -> _WrittenTemps:
        for binding in step.source_bindings:
            source = binding.spec
            if isinstance(source, TempSourceSpec) and source.temp_name not in self.fan_in_by_name:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.TEMP_NOT_PRODUCED.issue(
                        component=step.step_type, alias=binding.alias, temp_name=source.temp_name
                    )
                )
        target = step.target_binding.spec
        if not isinstance(target, TempSpec | TempFanInSpec):
            return self
        return self._with(target.temp_name, isinstance(target, TempFanInSpec), step.step_type)

    def _joined(
        self, before: _WrittenTemps, branch: _WrittenTemps, component: type[Any]
    ) -> _WrittenTemps:
        temps = self
        for name, fan_in in branch.fan_in_by_name.items():
            if name not in before.fan_in_by_name:
                temps = temps._with(name, fan_in, component)
        return temps

    def _with(self, name: str, fan_in: bool, component: type[Any]) -> _WrittenTemps:
        written = self.fan_in_by_name.get(name)
        if written is None:
            return _WrittenTemps({**self.fan_in_by_name, name: fan_in})
        if written and fan_in:
            return self
        if written != fan_in:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_TEMP_FAN_IN_MIX.issue(component=component, name=name)
            )
        raise ETLCompilationError.from_issue(
            ETLErrorCode.DUPLICATE_TEMP_NAME.issue(component=component, name=name)
        )


def validate_step_catalog(plan: StepPlan, catalog: TableDiscovery) -> None:
    """Validate a single step's sources and target against the catalog."""
    _CatalogTables(catalog).after_step(plan)


def validate_process_catalog(plan: ProcessPlan, catalog: TableDiscovery) -> None:
    """Validate all steps in a process against the catalog."""
    _CatalogTables(catalog).after_process(plan)


def validate_plan_catalog(plan: PipelinePlan, catalog: TableDiscovery) -> None:
    """Validate every table reference of the plan against the catalog."""
    _CatalogTables(catalog).after_pipeline(plan)


def validate_plan_temps(plan: PipelinePlan) -> None:
    """Validate that each temporary is written before it is read, under a name of its own."""
    _WrittenTemps().after_pipeline(plan)


__all__ = [
    "validate_plan_catalog",
    "validate_plan_temps",
    "validate_process_catalog",
    "validate_step_catalog",
]
