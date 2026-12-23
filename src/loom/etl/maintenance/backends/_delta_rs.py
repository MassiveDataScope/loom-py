"""delta-rs (deltalake) implementation of DeltaTableMaintainer.

This module is only imported when DeltaRsMaintainer is used — it is not part
of the ``loom.etl.maintenance`` top-level import path — so importing deltalake
at module level is safe and avoids hidden lazy-import latency at call time.
"""

from __future__ import annotations

import logging

from deltalake import DeltaTable

from loom.etl.event import ETLEvent, ETLKey
from loom.etl.maintenance._ops import CompactSpec, VacuumSpec, ZOrderSpec
from loom.etl.maintenance._protocol import LogResult, OptimizeResult, VacuumResult
from loom.etl.storage._location import PathLocation

_log = logging.getLogger(__name__)


class DeltaRsMaintainer:
    """Execute maintenance operations via the ``deltalake`` Python package (delta-rs)."""

    def _open(self, location: PathLocation) -> DeltaTable:
        """The Delta table at *location*."""
        return DeltaTable(location.uri, storage_options=location.driver_storage_options())

    def vacuum(self, location: PathLocation, spec: VacuumSpec) -> VacuumResult:
        """Run VACUUM on the Delta table at *location*."""
        deleted = self._open(location).vacuum(
            retention_hours=spec.retention_hours,
            dry_run=spec.dry_run,
            full=spec.full,
            commit_properties=location.write_options.commit_properties(),
        )
        _log.info(
            ETLEvent.TABLE_VACUUMED,
            extra={ETLKey.URI: location.uri, ETLKey.FILES: len(deleted)},
        )
        return VacuumResult(files_deleted=deleted)

    def compact(self, location: PathLocation, spec: CompactSpec) -> OptimizeResult:
        """Run bin-packing compaction on the Delta table at *location*."""
        options = location.write_options
        result = self._open(location).optimize.compact(
            target_size=spec.target_size,
            writer_properties=options.writer_properties(),
            commit_properties=options.commit_properties(),
        )
        _log.info(
            ETLEvent.TABLE_COMPACTED,
            extra={ETLKey.URI: location.uri, ETLKey.FILES: result["numFilesAdded"]},
        )
        return OptimizeResult(
            num_files_added=result["numFilesAdded"],
            num_files_removed=result["numFilesRemoved"],
        )

    def z_order(self, location: PathLocation, spec: ZOrderSpec) -> OptimizeResult:
        """Run Z-Order clustering on the Delta table at *location*."""
        options = location.write_options
        result = self._open(location).optimize.z_order(
            columns=spec.columns,
            target_size=spec.target_size,
            writer_properties=options.writer_properties(),
            commit_properties=options.commit_properties(),
        )
        _log.info(
            ETLEvent.TABLE_Z_ORDERED,
            extra={ETLKey.URI: location.uri, ETLKey.COLUMNS: spec.columns},
        )
        return OptimizeResult(
            num_files_added=result["numFilesAdded"],
            num_files_removed=result["numFilesRemoved"],
        )

    def checkpoint(self, location: PathLocation) -> LogResult:
        """Write a checkpoint of the log of the Delta table at *location*."""
        table = self._open(location)
        table.create_checkpoint()
        version = table.version()
        _log.info(
            ETLEvent.TABLE_CHECKPOINTED,
            extra={ETLKey.URI: location.uri, ETLKey.VERSION: version},
        )
        return LogResult(version=version)

    def clean_log(self, location: PathLocation) -> LogResult:
        """Delete the expired log entries of the Delta table at *location*.

        A table with ``delta.enableExpiredLogCleanup = false`` is left alone:
        delta-rs honours that property when it cleans after a commit, but not
        in ``cleanup_metadata``.
        """
        table = self._open(location)
        version = table.version()
        if not _allows_expired_log_cleanup(table):
            _log.info(
                ETLEvent.TABLE_LOG_CLEANUP_DISABLED,
                extra={ETLKey.URI: location.uri, ETLKey.VERSION: version},
            )
            return LogResult(version=version)
        table.cleanup_metadata()
        _log.info(
            ETLEvent.TABLE_LOG_CLEANED,
            extra={ETLKey.URI: location.uri, ETLKey.VERSION: version},
        )
        return LogResult(version=version)


def _allows_expired_log_cleanup(table: DeltaTable) -> bool:
    """Whether *table* lets expired log entries be deleted (the Delta default)."""
    setting = table.metadata().configuration.get("delta.enableExpiredLogCleanup", "true")
    return setting.strip().lower() != "false"
