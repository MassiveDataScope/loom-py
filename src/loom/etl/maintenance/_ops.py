"""Operation specs for Delta table maintenance.

These dataclasses are the compiled form of MaintainTable / MaintainSchema
declarations: they carry the final parameter values the backend executes.

Internal module — import them from :mod:`loom.etl.maintenance`.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, TypeAlias

from loom.core.errors import InvalidType, InvalidValue

if TYPE_CHECKING:
    from loom.etl.maintenance._protocol import (
        DeltaTableMaintainer,
        LogResult,
        OpSpec,
        OptimizeResult,
        VacuumResult,
    )
    from loom.etl.storage._config import TableRoute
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

    def __post_init__(self) -> None:
        """Refuse a column that is not a name.

        Raises:
            InvalidType: A column is not a string.
        """
        misplaced = [column for column in self.columns if not isinstance(column, str)]
        if misplaced:
            raise InvalidType(f"z_order_by takes column names as strings, got {misplaced!r}")

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> OptimizeResult:
        """Run this operation through *maintainer* on the table at *location*."""
        return maintainer.z_order(location, self)


@dataclass(frozen=True)
class CheckpointSpec:
    """A checkpoint of the table's log at its current version.

    Readers then replay only the commits after it, and the log entries it
    covers become eligible for :class:`CleanLogSpec`.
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
    :class:`CheckpointSpec`. A table with
    ``delta.enableExpiredLogCleanup = false`` keeps its log.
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

    Raises:
        InvalidValue: The built-in ops among *ops* contradict each other; see
            :meth:`DeclaredOps.check`.
    """

    table_ref: str
    ops: tuple[OpSpec, ...] = ()

    def __post_init__(self) -> None:
        DeclaredOps(self.ops).check(f"MaintenanceSpec({self.table_ref!r})")


@dataclass(frozen=True)
class DeclaredOps:
    """The ops declared for a table, in order, and the rules between the built-in ones.

    Args:
        ops: The declared ops, in the order they run; custom ops are allowed
            and no rule applies to them.
    """

    ops: tuple[OpSpec, ...]

    def check(self, owner: str) -> None:
        """Reject a declaration whose ops contradict each other.

        Args:
            owner: The declaration named in the error, e.g. ``MaintainTable('raw.events')``.

        Raises:
            InvalidValue: Both compact and Z-Order are declared, or
                ``clean_log()`` comes before ``checkpoint()``.
        """
        if self._has(CompactSpec) and self._has(ZOrderSpec):
            raise InvalidValue(f"{owner}: compact() and z_order_by() are mutually exclusive")
        if self._is_cleaned_before_checkpoint():
            raise InvalidValue(
                f"{owner}: clean_log() must come after checkpoint(), "
                "or it only deletes up to the previous checkpoint"
            )

    def specs_for(
        self, routes: Iterable[TableRoute], schemas: Iterable[str]
    ) -> list[MaintenanceSpec]:
        """One :class:`MaintenanceSpec` per Delta route whose name falls under *schemas*.

        No *schemas* matches every route. ``"raw"`` matches ``"raw.events"``
        but not ``"raw_backup.events"``.
        """
        prefixes = tuple(f"{schema}." for schema in schemas)
        return [
            MaintenanceSpec(table_ref=route.name, ops=self.ops)
            for route in routes
            if not route.store and (not prefixes or route.name.startswith(prefixes))
        ]

    def _has(self, kind: type[OpSpec]) -> bool:
        return any(isinstance(op, kind) for op in self.ops)

    def _is_cleaned_before_checkpoint(self) -> bool:
        kinds = [type(op) for op in self.ops]
        if CleanLogSpec not in kinds or CheckpointSpec not in kinds:
            return False
        return kinds.index(CleanLogSpec) < kinds.index(CheckpointSpec)
