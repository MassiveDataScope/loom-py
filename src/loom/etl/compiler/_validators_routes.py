"""Compile-time checks of the tables ``storage.tables`` routes to a store."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from loom.core.model.introspection import ModelDeclaration
from loom.etl.compiler._errors import ETLCompilationError, ETLErrorCode
from loom.etl.compiler._plan import StepPlan
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative.target._table import TableTargetSpec
from loom.etl.ports import StoreConnector
from loom.etl.storage._routing import TableRouting


@dataclass(frozen=True, slots=True)
class RoutedTables:
    """What the stores of the routed tables allow a step to declare.

    Args:
        routing: The tables routed to a store.
        connectors: The connector class of the run's engine for each store backend.
    """

    routing: TableRouting
    connectors: Mapping[str, type[StoreConnector]]

    def check(self, steps: Iterable[StepPlan]) -> None:
        """Refuse the first source or target of *steps* that its store cannot serve.

        Raises:
            ETLCompilationError: A store has no connector in the engine, a model is
                row-scoped, or a connector does not accept the write of a target.
        """
        for step in steps:
            for binding in step.source_bindings:
                if isinstance(binding.spec, ModelBoundSpec):
                    self._connector_of(step, binding.spec)
            target = step.target_binding.spec
            if isinstance(target, TableTargetSpec):
                self._check_write(step, target)

    def _connector_of(self, step: StepPlan, spec: ModelBoundSpec) -> type[StoreConnector] | None:
        """The connector of the store of *spec*, ``None`` for a table of the lake."""
        table = spec.table_ref.ref
        store = self.routing.store_of(table)
        if store is None:
            return None
        connector = self.connectors.get(store.backend)
        if connector is None:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.STORE_WITHOUT_CONNECTOR.issue(
                    component=step.step_type,
                    table_ref=table,
                    store=store.key,
                    backend=store.backend,
                )
            )
        if spec.model is not None and ModelDeclaration(spec.model).is_row_scoped:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.STORE_ROW_SCOPED.issue(
                    component=step.step_type, table_ref=table, store=store.key
                )
            )
        return connector

    def _check_write(self, step: StepPlan, target: TableTargetSpec) -> None:
        connector = self._connector_of(step, target)
        if connector is None or type(target) in connector.write_modes:
            return
        store = self.routing.stores[target.table_ref.ref]
        raise ETLCompilationError.from_issue(
            ETLErrorCode.STORE_WRITE_UNSUPPORTED.issue(
                component=step.step_type, table_ref=target.table_ref.ref, store=store.key
            )
        )


__all__ = ["RoutedTables"]
