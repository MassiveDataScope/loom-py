"""MaintenanceRunner — wires StorageConfig → DeltaRsMaintainer → MaintenanceStep."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse

if TYPE_CHECKING:
    from loom.etl.maintenance._protocol import DeltaTableMaintainer, OptimizeResult, VacuumResult
    from loom.etl.maintenance._step import MaintenanceStep
    from loom.etl.storage._config import StorageConfig

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.maintenance._builder import _expand_for_schemas
from loom.etl.maintenance._errors import MaintenanceError
from loom.etl.maintenance._ops import CompactSpec, MaintenanceSpec, VacuumSpec, ZOrderSpec
from loom.etl.maintenance._protocol import TableMaintenanceResult
from loom.etl.storage._config import StorageEngine
from loom.etl.storage._location import CatalogLocation, PathLocation
from loom.etl.storage._locator import StorageLocator

_log = logging.getLogger(__name__)


@dataclass
class MaintenanceReport:
    """Aggregate result of a maintenance run.

    Args:
        results: Per-table outcomes (one entry per table processed).
    """

    results: list[TableMaintenanceResult] = field(default_factory=list)

    @property
    def has_errors(self) -> bool:
        """``True`` when at least one table reported an error."""
        return any(not r.ok for r in self.results)

    def raise_if_errors(self) -> None:
        """Raise :class:`MaintenanceError` if any table failed.

        Useful as a Prefect flow gate::

            report = runner.run(NightlyMaintenance)
            report.raise_if_errors()
        """
        failed = [r for r in self.results if not r.ok]
        if failed:
            raise MaintenanceError(failed)


class MaintenanceRunner:
    """Execute a :class:`~loom.etl.maintenance.MaintenanceStep` against Delta tables.

    Construct via :meth:`from_config` for the standard delta-rs path::

        runner = MaintenanceRunner.from_config(config)
        report = runner.run(NightlyMaintenance)
        report.raise_if_errors()

    Tables are located through :class:`~loom.etl.storage.StorageLocator` for
    the engine of *config*. Maintenance opens path tables with delta-rs; a
    table the locator places in a catalog by name is not one it can open.

    Args:
        maintainer: Backend implementation (default: :class:`DeltaRsMaintainer`).
        config: Full storage config: where tables live, the
            :class:`MaintainSchema` expansion and :meth:`run_from_config`.
        missing_table_policy: ``"skip"`` logs and omits a table it cannot
            locate or that lives in a catalog by name; ``"error"`` raises.
    """

    def __init__(
        self,
        maintainer: DeltaTableMaintainer,
        config: StorageConfig,
        *,
        missing_table_policy: Literal["skip", "error"] = "skip",
    ) -> None:
        self._maintainer = maintainer
        self._locator = StorageLocator.from_config(config, StorageEngine(config.engine))
        self._config = config
        self._missing_table_policy: Literal["skip", "error"] = missing_table_policy

    @classmethod
    def from_config(
        cls,
        config: StorageConfig,
        *,
        missing_table_policy: Literal["skip", "error"] = "skip",
    ) -> MaintenanceRunner:
        """Build a :class:`MaintenanceRunner` from a :class:`StorageConfig`.

        Uses delta-rs (``deltalake`` package) as the only backend.

        Raises:
            ConfigError: A catalog entry of *config* names no catalog.
        """
        from loom.etl.maintenance.backends._delta_rs import DeltaRsMaintainer  # noqa: PLC0415

        return cls(DeltaRsMaintainer(), config, missing_table_policy=missing_table_policy)

    def run(
        self,
        step_cls: type[MaintenanceStep[Any]],
        params: Any = None,
    ) -> MaintenanceReport:
        """Execute all operations declared on *step_cls*.

        :class:`MaintainSchema` entries are expanded against the config at
        run time; :class:`MaintainTable` entries are compiled directly.

        Args:
            step_cls: A :class:`~loom.etl.maintenance.MaintenanceStep` subclass.
            params: Reserved for future parameterisation (currently unused).

        Returns:
            :class:`MaintenanceReport` with per-table results.
        """
        specs = self._resolve_specs(step_cls, params)
        results = [self._run_one(spec) for spec in specs]
        return MaintenanceReport(results=results)

    def run_from_config(self) -> MaintenanceReport:
        """Execute maintenance using the ``maintenance`` block in StorageConfig.

        Discovers all tables listed under the configured schema prefixes and
        applies the vacuum / compact / z-order settings from
        ``StorageConfig.maintenance``.

        Returns an empty :class:`MaintenanceReport` when no ``maintenance``
        config is defined or no matching tables are found.
        """
        mc = self._config.maintenance
        if not mc.schemas and not mc.vacuum and not mc.compact and not mc.z_order_by:
            _log.debug(EtlEvent.MAINTENANCE_NOT_CONFIGURED)
            return MaintenanceReport()

        vacuum_spec = (
            VacuumSpec(
                retention_hours=mc.vacuum.retention_hours,
                dry_run=mc.vacuum.dry_run,
                full=mc.vacuum.full,
            )
            if mc.vacuum
            else None
        )
        compact_spec: CompactSpec | None = CompactSpec() if mc.compact else None
        z_order_spec: ZOrderSpec | None = (
            ZOrderSpec(columns=list(mc.z_order_by)) if mc.z_order_by else None
        )

        if compact_spec is not None and z_order_spec is not None:
            raise ConfigError(
                "StorageConfig.maintenance: compact and z_order_by are mutually exclusive"
            )

        ops: tuple[VacuumSpec | CompactSpec | ZOrderSpec, ...] = tuple(
            s for s in [vacuum_spec, compact_spec, z_order_spec] if s is not None
        )
        specs = _expand_for_schemas(self._config.tables, mc.schemas, ops)
        return MaintenanceReport(results=[self._run_one(spec) for spec in specs])

    def _resolve_specs(
        self, step_cls: type[MaintenanceStep[Any]], params: Any
    ) -> list[MaintenanceSpec]:
        return [
            spec for op in step_cls().operations_for(params) for spec in op.resolve(self._config)
        ]

    def _resolve_location(self, table_ref: str) -> PathLocation | None:
        """The path *table_ref* lives at, applying the missing-table policy.

        Returns ``None`` when the table cannot be located or lives in a
        catalog by name and the policy is ``"skip"``; raises otherwise.
        """
        try:
            return self._path_location(TableRef(table_ref))
        except Exception as exc:
            if self._missing_table_policy == "skip":
                _log.warning(
                    EtlEvent.MAINTENANCE_TABLE_SKIPPED,
                    extra={EtlKey.TABLE: table_ref},
                    exc_info=exc,
                )
                return None
            raise

    def _path_location(self, ref: TableRef) -> PathLocation:
        """The path *ref* lives at.

        Raises:
            InvalidUse: *ref* lives in a catalog by name, which delta-rs cannot open.
        """
        match self._locator.locate_table(ref):
            case PathLocation() as location:
                return location
            case CatalogLocation(name=name):
                raise InvalidUse(
                    f"Maintenance opens Delta tables by path; {ref.ref!r} is the catalog "
                    f"table {name!r}. Maintain it through the catalog's engine."
                )

    def _run_one(self, spec: MaintenanceSpec) -> TableMaintenanceResult:
        """Execute all ops for one table, catching errors per table."""
        location = self._resolve_location(spec.table_ref)
        if location is None:
            return TableMaintenanceResult(table_ref=spec.table_ref)

        t0 = time.monotonic()
        op_results: dict[str, VacuumResult | OptimizeResult] = {}
        error: Exception | None = None

        try:
            for op in spec.ops:
                op_results[op.name] = op.execute(self._maintainer, location)
        except Exception as exc:
            error = exc
            _log.exception(EtlEvent.MAINTENANCE_FAILED, extra={EtlKey.TABLE: spec.table_ref})

        return TableMaintenanceResult(
            table_ref=spec.table_ref,
            op_results=op_results,
            error=error,
            duration_seconds=time.monotonic() - t0,
        )
