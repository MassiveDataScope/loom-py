"""Operation specs for Delta table maintenance.

These dataclasses are the compiled form of MaintainTable / MaintainSchema
declarations: they carry the final parameter values the backend executes.

Internal module — import them from :mod:`loom.etl.maintenance`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, TypeAlias

if TYPE_CHECKING:
    from loom.etl.maintenance._protocol import (
        DeltaTableMaintainer,
        LogResult,
        OpSpec,
        OptimizeResult,
        VacuumResult,
    )
    from loom.etl.storage._location import PathLocation


@dataclass(frozen=True)
class VacuumSpec:
    """Parameters for a VACUUM operation.

    Args:
        retention_hours: Files older than this are eligible for deletion.
            ``None`` uses the table's ``delta.deletedFileRetentionDuration``
            property (default 168 hours / 7 days).
        dry_run: When ``True`` (the default), lists eligible files without
            deleting them.  Set ``dry_run=False`` explicitly in production.
        full: When ``True``, also deletes every file under the table
            directory that the Delta log does not reference and that is
            older than the retention, whoever wrote it; only names starting
            with an underscore are kept.  ``False`` (the default) deletes
            only the files the log records as removed.
    """

    name: ClassVar[str] = "vacuum"
    retention_hours: int | None = None
    dry_run: bool = True
    full: bool = False

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> VacuumResult:
        """Run this operation through *maintainer* on the table at *location*."""
        return maintainer.vacuum(location, self)


@dataclass(frozen=True)
class CompactSpec:
    """Parameters for a file compaction (bin-packing) operation.

    Args:
        target_size: Target output file size in bytes.  ``None`` lets
            delta-rs choose based on the table's configuration.
    """

    name: ClassVar[str] = "compact"
    target_size: int | None = None

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> OptimizeResult:
        """Run this operation through *maintainer* on the table at *location*."""
        return maintainer.compact(location, self)


@dataclass(frozen=True)
class ZOrderSpec:
    """Parameters for a Z-Order clustering operation.

    Args:
        columns: Columns to Z-Order by.  Must be non-empty.
        target_size: Target output file size in bytes.  ``None`` uses
            delta-rs default.
    """

    name: ClassVar[str] = "z_order"
    columns: list[str] = field(default_factory=list)
    target_size: int | None = None

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> OptimizeResult:
        """Run this operation through *maintainer* on the table at *location*."""
        return maintainer.z_order(location, self)


@dataclass(frozen=True)
class CheckpointSpec:
    """A checkpoint of the table's log at its current version.

    Readers then replay only the commits after it instead of every JSON
    commit since the last automatic checkpoint, which delta-rs writes every
    100 commits.
    """

    name: ClassVar[str] = "checkpoint"

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> LogResult:
        """Run this operation through *maintainer* on the table at *location*."""
        return maintainer.checkpoint(location)


@dataclass(frozen=True)
class CleanLogSpec:
    """Deletion of the log entries older than ``delta.logRetentionDuration``.

    The retention is the table's property (30 days by default). Only entries
    a checkpoint covers are deleted, so declare it after
    :class:`CheckpointSpec`.
    """

    name: ClassVar[str] = "clean_log"

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> LogResult:
        """Run this operation through *maintainer* on the table at *location*."""
        return maintainer.clean_log(location)


BuiltInOp: TypeAlias = VacuumSpec | CompactSpec | ZOrderSpec | CheckpointSpec | CleanLogSpec
"""The op specs the builders and the config-driven block declare."""


@dataclass(frozen=True)
class MaintenanceSpec:
    """The ops to run, in order, against one table.

    :meth:`~loom.etl.maintenance.OperationDeclaration.resolve` returns one per
    table; the runner resolves ``table_ref`` to a location and runs each op.

    Args:
        table_ref: Logical table reference (e.g. ``"raw.events"``).
        ops: Operations to execute against the table, in order.
    """

    table_ref: str
    ops: tuple[OpSpec, ...] = ()
