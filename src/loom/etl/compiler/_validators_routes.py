"""Compile-time checks of the tables ``storage.tables`` routes to a store."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial

from loom.core.config import ConfigError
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
        routing: The tables routed to a store; ``None`` when the compiler does not know
            them, so no table can be said to be of the lake.
        connectors: The connector class of the run's engine for each store backend.
    """

    routing: TableRouting | None
    connectors: Mapping[str, type[StoreConnector]]

    def check(self, steps: Iterable[StepPlan]) -> None:
        """Refuse the first source or target of *steps* that its store or the lake cannot serve.

        Raises:
            ETLCompilationError: A store has no connector in the engine, a model is
                row-scoped, a model declares a ``__table__`` its store does not use, or
                a connector does not accept the write of a target or one of its options.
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
        if self.routing is None:
            return None
        store = self.routing.store_of(table)
        if store is None:
            self._check_model(step, spec, StoreConnector.check_model, "of the lake")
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
        self._check_model(step, spec, connector.check_model, f"of store '{store.key}'")
        return connector

    @staticmethod
    def _check_model(
        step: StepPlan, spec: ModelBoundSpec, check: Callable[[type], None], place: str
    ) -> None:
        if spec.model is None:
            return
        try:
            check(spec.model)
        except ConfigError as exc:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.STORE_MODEL_REFUSED.issue(
                    component=step.step_type,
                    table_ref=spec.table_ref.ref,
                    place=place,
                    reason=str(exc),
                )
            ) from exc

    def _check_write(self, step: StepPlan, target: TableTargetSpec) -> None:
        connector = self._connector_of(step, target)
        if connector is None or self.routing is None:
            return
        store = self.routing.stores[target.table_ref.ref]
        refused = partial(
            ETLErrorCode.STORE_WRITE_UNSUPPORTED.issue,
            component=step.step_type,
            table_ref=target.table_ref.ref,
            store=store.key,
        )
        if type(target) not in connector.write_modes:
            raise ETLCompilationError.from_issue(refused(reason="this write"))
        try:
            connector.check_write(target)
        except ConfigError as exc:
            raise ETLCompilationError.from_issue(refused(reason=str(exc))) from exc


__all__ = ["RoutedTables"]
