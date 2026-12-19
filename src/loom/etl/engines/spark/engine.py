"""Spark ETL engine for ETL runner wiring."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, cast

from loom.core.errors import InvalidUse
from loom.etl.checkpoint._options import CheckpointEncryption
from loom.etl.engines.spark._checkpoint import SparkCheckpointIO
from loom.etl.engines.spark._reader import SparkSourceReader
from loom.etl.engines.spark._writer import SparkTargetWriter
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import RecordFrameTargetWriter, TargetLineageWriter
from loom.etl.ports.contracts import (
    ClientCommandExecutor,
    EtlEngine,
    RunBackends,
    SourceReader,
    TargetWriter,
)
from loom.etl.storage._config import StorageConfig, StorageEngine
from loom.etl.storage._locator import StorageLocator

_log = logging.getLogger(__name__)


class SparkEtlEngine(EtlEngine):
    """The Spark engine of the ``loom.etl.engines`` entry point group."""

    def for_run(self, storage: StorageConfig, spark: Any = None) -> SparkRunBackends:
        """Bind the engine to *storage* and the session *spark*.

        Raises:
            InvalidUse: No session is given.
        """
        if spark is None:
            raise InvalidUse(
                "A SparkSession is required for the Spark ETL engine. "
                "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
            )
        return SparkRunBackends(storage, spark)


@dataclass(frozen=True, slots=True)
class SparkRunBackends(RunBackends):
    """What the Spark engine builds for one run.

    Args:
        storage: Resolved storage config of the run.
        session: Active SparkSession of the run.
    """

    storage: StorageConfig
    session: Any

    def io(self) -> tuple[SourceReader, TargetWriter]:
        """Build the Spark reader and writer."""
        locator = StorageLocator.from_config(self.storage, StorageEngine.SPARK)
        file_locator = self.storage.to_file_locator()
        return (
            SparkSourceReader(self.session, locator, file_locator=file_locator),
            SparkTargetWriter(
                self.session,
                locator,
                missing_table_policy=self.storage.missing_table_policy,
                file_locator=file_locator,
            ),
        )

    def lineage_writer(self, lineage: LineageConfig) -> TargetLineageWriter:
        """Build the writer of the lineage tables *lineage* places."""
        target_writer = SparkTargetWriter(
            self.session,
            lineage.locator(self.storage, StorageEngine.SPARK),
            missing_table_policy=self.storage.missing_table_policy,
        )
        return TargetLineageWriter(cast(RecordFrameTargetWriter, target_writer))

    def client_executor(self) -> ClientCommandExecutor | None:
        """Return ``None``: ClickHouse client steps do not apply to Spark yet."""
        return None

    def checkpoint_io(self) -> SparkCheckpointIO:
        """Build the checkpoint I/O of the session, warning of encryption options it ignores."""
        encryption = CheckpointEncryption.from_storage(
            self.storage.checkpoint_storage_options or {}
        )
        if encryption.options:
            _log.warning(
                EtlEvent.CHECKPOINT_ENCRYPTION_IGNORED,
                extra={EtlKey.OPTION_KEYS: sorted(encryption.options)},
            )
        return SparkCheckpointIO(self.session)


__all__ = ["SparkEtlEngine", "SparkRunBackends"]
