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
class CatalogTables:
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
                branch = CatalogTables(self.catalog, set(before))
                branch.add_process(process)
                self.created |= branch.created

    def add_process(self, plan: ProcessPlan) -> None:
        for node in plan.nodes:
            if isinstance(node, StepPlan):
                self.add_step(node)
                continue
            before = frozenset(self.created)
            for step in node.plans:
                branch = CatalogTables(self.catalog, set(before))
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
class WrittenTemps:
    """Temporaries written before a point of the plan, each with the first target that wrote it.

    Members of a parallel group cannot read each other's temporaries, but their names
    still must not clash.
    """

    targets: dict[str, TempSpec | TempFanInSpec] = field(default_factory=dict)

    def add_pipeline(self, plan: PipelinePlan) -> None:
        self._refuse_shared_parts(plan)
        for node in plan.nodes:
            if isinstance(node, ProcessPlan):
                self.add_process(node)
                continue
            before = dict(self.targets)
            for process in node.plans:
                branch = WrittenTemps(dict(before))
                branch.add_process(process)
                self._join(branch, before, process.process_type)

    @staticmethod
    def _refuse_shared_parts(plan: PipelinePlan) -> None:
        """Refuse two fan-in writers whose parts would be one file, on any disk."""
        parts: set[tuple[str, str]] = set()
        for step in plan.steps:
            target = step.target_binding.spec
            if not isinstance(target, TempFanInSpec):
                continue
            part = (target.temp_name, step.name.casefold())
            if part in parts:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.DUPLICATE_FAN_IN_WRITER.issue(
                        component=step.step_type, name=target.temp_name
                    )
                )
            parts.add(part)

    def add_process(self, plan: ProcessPlan) -> None:
        for node in plan.nodes:
            if isinstance(node, StepPlan):
                self.add_step(node)
                continue
            before = dict(self.targets)
            for step in node.plans:
                branch = WrittenTemps(dict(before))
                branch.add_step(step)
                self._join(branch, before, step.step_type)

    def add_step(self, step: StepPlan) -> None:
        for binding in step.source_bindings:
            source = binding.spec
            if isinstance(source, TempSourceSpec) and source.temp_name not in self.targets:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.TEMP_NOT_PRODUCED.issue(
                        component=step.step_type, alias=binding.alias, temp_name=source.temp_name
                    )
                )
        target = step.target_binding.spec
        if isinstance(target, TempSpec | TempFanInSpec):
            self._add(target, step.step_type)

    def _join(
        self,
        branch: WrittenTemps,
        before: Mapping[str, TempSpec | TempFanInSpec],
        component: type[Any],
    ) -> None:
        for name, target in branch.targets.items():
            if name not in before:
                self._add(target, component)

    def _add(self, target: TempSpec | TempFanInSpec, component: type[Any]) -> None:
        name = target.temp_name
        written = self.targets.get(name)
        if written is None:
            self.targets[name] = target
            return
        if isinstance(written, TempFanInSpec) != isinstance(target, TempFanInSpec):
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_TEMP_FAN_IN_MIX.issue(component=component, name=name)
            )
        if isinstance(target, TempSpec):
            raise ETLCompilationError.from_issue(
                ETLErrorCode.DUPLICATE_TEMP_NAME.issue(component=component, name=name)
            )
        if written.temp_scope is not target.temp_scope:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_TEMP_SCOPE_MIX.issue(
                    component=component,
                    name=name,
                    first=written.temp_scope.name,
                    second=target.temp_scope.name,
                )
            )


__all__ = ["CatalogTables", "WrittenTemps"]
