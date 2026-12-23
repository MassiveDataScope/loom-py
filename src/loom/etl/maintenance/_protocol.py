"""Backend protocol and result types for Delta table maintenance."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, Protocol, TypeAlias, runtime_checkable

if TYPE_CHECKING:
    from loom.etl.maintenance._ops import CompactSpec, MaintenanceSpec, VacuumSpec, ZOrderSpec
    from loom.etl.storage._config import StorageConfig
    from loom.etl.storage._location import PathLocation


@runtime_checkable
class OperationDeclaration(Protocol):
    """Unified interface for declarative operation builders.

    Both :class:`~loom.etl.maintenance.MaintainTable` and
    :class:`~loom.etl.maintenance.MaintainSchema` implement this Protocol
    so the runner can iterate them uniformly without isinstance branching.
    """

    def resolve(self, config: StorageConfig) -> list[MaintenanceSpec]: ...


@dataclass
class VacuumResult:
    """Result of a VACUUM operation.

    Args:
        files_deleted: Paths of the files that were deleted (or that *would*
            be deleted when ``dry_run=True``).
    """

    files_deleted: list[str] = field(default_factory=list)


@dataclass
class OptimizeResult:
    """Result of a compaction or Z-Order operation.

    Uses counts (not lists) — consistent with the ``numFilesAdded`` /
    ``numFilesRemoved`` keys returned by the deltalake metrics dict.
    """

    num_files_added: int = 0
    num_files_removed: int = 0


@dataclass
class LogResult:
    """Result of a transaction-log operation: a checkpoint or a log cleanup.

    Neither operation commits, so ``version`` is the version the table was
    at, not a new one. A log cleanup does not report how many entries it
    deleted, nor whether it deleted any.

    Args:
        version: Table version the operation ran at.
    """

    version: int


OpResult: TypeAlias = VacuumResult | OptimizeResult | LogResult
"""What one maintenance operation returns."""


@runtime_checkable
class OpSpec(Protocol):
    """Protocol implemented by the built-in op specs — and any custom op.

    Each spec knows how to dispatch itself against a DeltaTableMaintainer.
    Adding a new operation type requires only a new spec class; the runner
    does not change.
    """

    name: ClassVar[str]

    def execute(
        self,
        maintainer: DeltaTableMaintainer,
        location: PathLocation,
    ) -> OpResult:
        """Run this operation on the Delta table at *location*."""
        ...


@dataclass
class TableMaintenanceResult:
    """Per-table maintenance outcome.

    Args:
        table_ref: Logical table reference (e.g. ``"raw.events"``).
        op_results: Keyed results for each op that ran, by ``op.name``.
        error: Exception caught during execution, or ``None`` on success.
        duration_seconds: Wall-clock time for all ops on this table.
    """

    table_ref: str
    op_results: dict[str, OpResult] = field(default_factory=dict)
    error: Exception | None = None
    duration_seconds: float = 0.0

    @property
    def ok(self) -> bool:
        """``True`` when no error occurred."""
        return self.error is None

    @property
    def vacuum(self) -> VacuumResult | None:
        result = self.op_results.get("vacuum")
        return result if isinstance(result, VacuumResult) else None

    @property
    def compact(self) -> OptimizeResult | None:
        result = self.op_results.get("compact")
        return result if isinstance(result, OptimizeResult) else None

    @property
    def z_order(self) -> OptimizeResult | None:
        result = self.op_results.get("z_order")
        return result if isinstance(result, OptimizeResult) else None

    @property
    def checkpoint(self) -> LogResult | None:
        result = self.op_results.get("checkpoint")
        return result if isinstance(result, LogResult) else None

    @property
    def clean_log(self) -> LogResult | None:
        result = self.op_results.get("clean_log")
        return result if isinstance(result, LogResult) else None


@runtime_checkable
class DeltaTableMaintainer(Protocol):
    """Protocol for executing maintenance operations on a single Delta table.

    Implementations receive the table's :class:`~loom.etl.storage.PathLocation`,
    so every delta-rs call carries its ``storage_options`` and write options,
    as :class:`~loom.etl.engines.polars._writer.PolarsTargetWriter` does.
    """

    def vacuum(self, location: PathLocation, spec: VacuumSpec) -> VacuumResult:
        """Run VACUUM on the table at *location*."""
        ...

    def compact(self, location: PathLocation, spec: CompactSpec) -> OptimizeResult:
        """Run bin-packing compaction on the table at *location*."""
        ...

    def z_order(self, location: PathLocation, spec: ZOrderSpec) -> OptimizeResult:
        """Run Z-Order clustering on the table at *location*."""
        ...

    def checkpoint(self, location: PathLocation) -> LogResult:
        """Write a checkpoint of the table's log at its current version."""
        ...

    def clean_log(self, location: PathLocation) -> LogResult:
        """Delete the log entries older than ``delta.logRetentionDuration``.

        Only entries a checkpoint already covers are deleted, so run it after
        :meth:`checkpoint`. A table with ``delta.enableExpiredLogCleanup =
        false`` keeps its log: the call deletes nothing.
        """
        ...
