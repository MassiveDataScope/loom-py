"""Delta table maintenance — backend-agnostic vacuum, compact, Z-Order and log upkeep.

Public API
----------

Authoring::

    from loom.etl.maintenance import MaintenanceStep, MaintainTable, MaintainSchema

Running::

    from loom.etl.maintenance import MaintenanceRunner, MaintenanceReport

Result types::

    from loom.etl.maintenance import (
        VacuumResult,
        OptimizeResult,
        LogResult,
        TableMaintenanceResult,
        MaintenanceError,
    )

Backend protocol (for custom implementations)::

    from loom.etl.maintenance import DeltaTableMaintainer

Operation specs (for custom operations and backends)::

    from loom.etl.maintenance import (
        MaintenanceSpec,
        OpSpec,
        OperationDeclaration,
        VacuumSpec,
        CompactSpec,
        ZOrderSpec,
        CheckpointSpec,
        CleanLogSpec,
    )

Example::

    class NightlyMaintenance(MaintenanceStep[None]):
        operations = [
            MaintainSchema("raw")
                .vacuum(retention_hours=168, dry_run=False)
                .compact()
                .checkpoint()
                .clean_log(),
            MaintainTable("staging.orders")
                .vacuum(dry_run=False)
                .z_order_by(["run_date", "_id"]),
        ]

    runner = MaintenanceRunner.from_config(config)
    report = runner.run(NightlyMaintenance)
    report.raise_if_errors()

Custom operations
-----------------

An operation is any class implementing :class:`OpSpec`: a ``name`` class
variable, which keys its result in :attr:`TableMaintenanceResult.op_results`,
and an ``execute(maintainer, location)`` method, which receives the table's
:class:`~loom.etl.storage.PathLocation` and returns a :class:`VacuumResult`,
an :class:`OptimizeResult` or a :class:`LogResult`, or a subclass of one
that carries what the op reports (:data:`OpResult`). To run it, wrap a
declaration in an :class:`OperationDeclaration` whose ``resolve`` appends the
op to each :class:`MaintenanceSpec`; appended last, it runs after any
``clean_log()``, so a new log retention applies from the next run::

    from dataclasses import dataclass, replace
    from typing import ClassVar

    from deltalake import DeltaTable

    @dataclass
    class RetentionResult(LogResult):
        retention: str = ""

    @dataclass(frozen=True)
    class LogRetentionSpec:
        name: ClassVar[str] = "log_retention"
        retention: str = "interval 7 days"

        def execute(self, maintainer, location) -> RetentionResult:
            options = location.driver_storage_options()
            table = DeltaTable(location.uri, storage_options=options)
            table.alter.set_table_properties({"delta.logRetentionDuration": self.retention})
            return RetentionResult(version=table.version(), retention=self.retention)

    class WithLogRetention:
        def __init__(self, inner: OperationDeclaration) -> None:
            self._inner = inner

        def resolve(self, config: StorageConfig) -> list[MaintenanceSpec]:
            return [
                replace(spec, ops=(*spec.ops, LogRetentionSpec()))
                for spec in self._inner.resolve(config)
            ]

    class NightlyMaintenance(MaintenanceStep[None]):
        operations = [WithLogRetention(MaintainSchema("raw").vacuum(dry_run=False))]
"""

from loom.etl.maintenance._builder import MaintainSchema, MaintainTable
from loom.etl.maintenance._errors import MaintenanceError
from loom.etl.maintenance._ops import (
    CheckpointSpec,
    CleanLogSpec,
    CompactSpec,
    MaintenanceSpec,
    VacuumSpec,
    ZOrderSpec,
)
from loom.etl.maintenance._protocol import (
    DeltaTableMaintainer,
    LogResult,
    OperationDeclaration,
    OpResult,
    OpSpec,
    OptimizeResult,
    TableMaintenanceResult,
    VacuumResult,
)
from loom.etl.maintenance._runner import MaintenanceReport, MaintenanceRunner
from loom.etl.maintenance._step import MaintenanceStep

__all__ = [
    "MaintenanceStep",
    "MaintainTable",
    "MaintainSchema",
    "MaintenanceRunner",
    "MaintenanceReport",
    "MaintenanceError",
    "VacuumResult",
    "OptimizeResult",
    "LogResult",
    "OpResult",
    "TableMaintenanceResult",
    "DeltaTableMaintainer",
    "OperationDeclaration",
    "OpSpec",
    "MaintenanceSpec",
    "VacuumSpec",
    "CompactSpec",
    "ZOrderSpec",
    "CheckpointSpec",
    "CleanLogSpec",
]
