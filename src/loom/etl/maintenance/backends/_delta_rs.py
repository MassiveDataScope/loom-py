"""delta-rs (deltalake) implementation of DeltaTableMaintainer.

This module is only imported when DeltaRsMaintainer is used — it is not part
of the ``loom.etl.maintenance`` top-level import path — so importing deltalake
at module level is safe and avoids hidden lazy-import latency at call time.
"""

from __future__ import annotations

import logging

from deltalake import CommitProperties, DeltaTable, WriterProperties

from loom.etl.event import EtlEvent, EtlKey
from loom.etl.maintenance._ops import CompactSpec, VacuumSpec, ZOrderSpec
from loom.etl.maintenance._protocol import OptimizeResult, VacuumResult
from loom.etl.storage._location import PathLocation

_log = logging.getLogger(__name__)


class DeltaRsMaintainer:
    """Execute maintenance operations via the ``deltalake`` Python package (delta-rs)."""

    def _open(
        self, location: PathLocation
    ) -> tuple[DeltaTable, WriterProperties | None, CommitProperties | None]:
        """Open the Delta table at *location* with the properties its writes take."""
        options = location.write_options
        dt = DeltaTable(location.uri, storage_options=location.storage_options or {})
        return dt, options.writer_properties(), options.commit_properties()

    def vacuum(self, location: PathLocation, spec: VacuumSpec) -> VacuumResult:
        """Run VACUUM on the Delta table at *location*."""
        dt, _writer, commit = self._open(location)
        deleted = dt.vacuum(
            retention_hours=spec.retention_hours,
            dry_run=spec.dry_run,
            full=spec.full,
            commit_properties=commit,
        )
        _log.info(
            EtlEvent.TABLE_VACUUMED,
            extra={EtlKey.URI: location.uri, EtlKey.FILES: len(deleted)},
        )
        return VacuumResult(files_deleted=deleted)

    def compact(self, location: PathLocation, spec: CompactSpec) -> OptimizeResult:
        """Run bin-packing compaction on the Delta table at *location*."""
        dt, writer, commit = self._open(location)
        result = dt.optimize.compact(
            target_size=spec.target_size,
            writer_properties=writer,
            commit_properties=commit,
        )
        _log.info(
            EtlEvent.TABLE_COMPACTED,
            extra={EtlKey.URI: location.uri, EtlKey.FILES: result["numFilesAdded"]},
        )
        return OptimizeResult(
            num_files_added=result["numFilesAdded"],
            num_files_removed=result["numFilesRemoved"],
        )

    def z_order(self, location: PathLocation, spec: ZOrderSpec) -> OptimizeResult:
        """Run Z-Order clustering on the Delta table at *location*."""
        dt, writer, commit = self._open(location)
        result = dt.optimize.z_order(
            columns=spec.columns,
            target_size=spec.target_size,
            writer_properties=writer,
            commit_properties=commit,
        )
        _log.info(
            EtlEvent.TABLE_Z_ORDERED,
            extra={EtlKey.URI: location.uri, EtlKey.COLUMNS: spec.columns},
        )
        return OptimizeResult(
            num_files_added=result["numFilesAdded"],
            num_files_removed=result["numFilesRemoved"],
        )
