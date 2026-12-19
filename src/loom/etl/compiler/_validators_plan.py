"""Plan-level compile-time validators (catalog and temp checks)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from loom.core.schema import SchemaMode
from loom.etl.compiler._errors import ETLCompilationError, ETLErrorCode
from loom.etl.compiler._plan import (
    PipelinePlan,
    ProcessPlan,
    StepPlan,
)
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source._specs import TableSourceSpec, TempSourceSpec
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.ports.contracts import TableDiscovery


@dataclass
class _CatalogTables:
    """Tables a point of the plan can use: the catalog's and those created before it.

    Members of a parallel group all start from the same tables, so none sees what a
    sibling creates; the nodes after the group see what every member created.
    """

    catalog: TableDiscovery
    created: set[str] = field(default_factory=set)

    def add_pipeline(self, plan: PipelinePlan) -> None:
        for node in plan.nodes:
            if isinstance(node, ProcessPlan):
                self.add_process(node)
                continue
            before = frozenset(self.created)
            for process in node.plans:
                branch = _CatalogTables(self.catalog, set(before))
                branch.add_process(process)
                self.created |= branch.created

    def add_process(self, plan: ProcessPlan) -> None:
        for node in plan.nodes:
            if isinstance(node, StepPlan):
                self.add_step(node)
                continue
            before = frozenset(self.created)
            for step in node.plans:
                branch = _CatalogTables(self.catalog, set(before))
                branch.add_step(step)
                self.created |= branch.created

    def add_step(self, step: StepPlan) -> None:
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
        table: Any = getattr(target, "table_ref", None)
        ref = getattr(table, "ref", None)
        schema_mode = getattr(target, "schema_mode", None)
        if not isinstance(ref, str) or schema_mode is None:
            return
        if schema_mode == SchemaMode.OVERWRITE:
            self.created.add(ref)
        elif not self._has(table):
            raise ETLCompilationError.from_issue(
                ETLErrorCode.UNKNOWN_TARGET_TABLE.issue(component=step.step_type, table_ref=ref)
            )

    def _has(self, table: TableRef) -> bool:
        return table.ref in self.created or self.catalog.exists(table)


@dataclass
class _WrittenTemps:
    """Temporaries written before a point of the plan, each with whether it is fan-in.

    Members of a parallel group cannot read each other's temporaries, but their names
    still must not clash.
    """

    fan_in_by_name: dict[str, bool] = field(default_factory=dict)

    def add_pipeline(self, plan: PipelinePlan) -> None:
        for node in plan.nodes:
            if isinstance(node, ProcessPlan):
                self.add_process(node)
                continue
            before = dict(self.fan_in_by_name)
            for process in node.plans:
                branch = _WrittenTemps(dict(before))
                branch.add_process(process)
                self._join(branch, before, process.process_type)

    def add_process(self, plan: ProcessPlan) -> None:
        for node in plan.nodes:
            if isinstance(node, StepPlan):
                self.add_step(node)
                continue
            before = dict(self.fan_in_by_name)
            for step in node.plans:
                branch = _WrittenTemps(dict(before))
                branch.add_step(step)
                self._join(branch, before, step.step_type)

    def add_step(self, step: StepPlan) -> None:
        for binding in step.source_bindings:
            source = binding.spec
            if isinstance(source, TempSourceSpec) and source.temp_name not in self.fan_in_by_name:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.TEMP_NOT_PRODUCED.issue(
                        component=step.step_type, alias=binding.alias, temp_name=source.temp_name
                    )
                )
        target = step.target_binding.spec
        if isinstance(target, TempSpec | TempFanInSpec):
            self._add(target.temp_name, isinstance(target, TempFanInSpec), step.step_type)

    def _join(
        self, branch: _WrittenTemps, before: Mapping[str, bool], component: type[Any]
    ) -> None:
        for name, fan_in in branch.fan_in_by_name.items():
            if name not in before:
                self._add(name, fan_in, component)

    def _add(self, name: str, fan_in: bool, component: type[Any]) -> None:
        written = self.fan_in_by_name.get(name)
        if written is None:
            self.fan_in_by_name[name] = fan_in
            return
        if written and fan_in:
            return
        if written != fan_in:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_TEMP_FAN_IN_MIX.issue(component=component, name=name)
            )
        raise ETLCompilationError.from_issue(
            ETLErrorCode.DUPLICATE_TEMP_NAME.issue(component=component, name=name)
        )


def validate_step_catalog(plan: StepPlan, catalog: TableDiscovery) -> None:
    """Validate a single step's sources and target against the catalog."""
    _CatalogTables(catalog).add_step(plan)


def validate_process_catalog(plan: ProcessPlan, catalog: TableDiscovery) -> None:
    """Validate all steps in a process against the catalog."""
    _CatalogTables(catalog).add_process(plan)


def validate_plan_catalog(plan: PipelinePlan, catalog: TableDiscovery) -> None:
    """Validate every table reference of the plan against the catalog."""
    _CatalogTables(catalog).add_pipeline(plan)


def validate_plan_temps(plan: PipelinePlan) -> None:
    """Validate that each temporary is written before it is read, under a name of its own."""
    _WrittenTemps().add_pipeline(plan)


__all__ = [
    "validate_plan_catalog",
    "validate_plan_temps",
    "validate_process_catalog",
    "validate_step_catalog",
]
