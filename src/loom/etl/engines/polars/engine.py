"""Polars ETL engine for ETL runner wiring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

from loom.connections.aws import AwsClients
from loom.connections.mongo import mongo_island
from loom.etl.engines.polars._checkpoint import PolarsCheckpointIO
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.engines.polars._writer_registry import WriterRegistry
from loom.etl.engines.polars.sources._clickhouse import ClickHouseSourceReader
from loom.etl.engines.polars.sources._dynamodb import DynamoDBSourceReader
from loom.etl.engines.polars.sources._mongo import MongoSourceReader
from loom.etl.engines.polars.targets._clickhouse import (
    ClickHouseClientExecutor,
    ClickHouseTargetWriter,
)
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


class PolarsEtlEngine(EtlEngine):
    """The Polars engine of the ``loom.etl.engines`` entry point group.

    Args:
        clients: The AWS clients the DynamoDB reader takes its client from;
            the provider owns its own when none is given.
    """

    def __init__(self, clients: AwsClients | None = None) -> None:
        self._clients = clients or AwsClients()

    def for_run(self, storage: StorageConfig, spark: Any = None) -> PolarsRunBackends:
        """Bind the engine to *storage*; a Spark session plays no part on Polars."""
        return PolarsRunBackends(storage, self._clients)


@dataclass(frozen=True, slots=True)
class PolarsRunBackends(RunBackends):
    """What the Polars engine builds for one run.

    Args:
        storage: Resolved storage config of the run.
        clients: The AWS clients the DynamoDB reader takes its client from.
    """

    storage: StorageConfig
    clients: AwsClients

    def io(self) -> tuple[SourceReader, TargetWriter]:
        """Build the Polars reader and writer, with the ClickHouse writer when configured.

        Raises:
            MissingExtraError: ``storage.mongo`` is set and the ``mongo`` extra is not installed.
        """
        storage = self.storage
        locator = StorageLocator.from_config(storage, StorageEngine.POLARS)
        file_locator = storage.to_file_locator()
        mongo_reader = (
            MongoSourceReader(
                mongo_island().build_mongo_client(storage.mongo), storage.mongo.database
            )
            if storage.mongo is not None
            else MongoSourceReader()
        )
        clickhouse_reader = ClickHouseSourceReader(connection=storage.clickhouse)
        dynamodb_reader = (
            DynamoDBSourceReader(self.clients.client("dynamodb", storage.dynamodb))
            if storage.dynamodb is not None
            else DynamoDBSourceReader()
        )
        polars_reader = PolarsSourceReader(
            locator,
            file_locator=file_locator,
            mongo_reader=mongo_reader,
            clickhouse_reader=clickhouse_reader,
            dynamodb_reader=dynamodb_reader,
        )
        polars_writer = PolarsTargetWriter(
            locator,
            missing_table_policy=storage.missing_table_policy,
            file_locator=file_locator,
            audit_config=storage.audit,
        )
        writer: TargetWriter
        if storage.clickhouse is not None:
            writer = WriterRegistry(
                polars_writer,
                extra={"clickhouse": ClickHouseTargetWriter(connection=storage.clickhouse)},
            )
        else:
            writer = polars_writer
        return (polars_reader, writer)

    def lineage_writer(self, lineage: LineageConfig) -> TargetLineageWriter:
        """Build the writer of the lineage tables *lineage* places."""
        target_writer = PolarsTargetWriter(
            lineage.locator(self.storage, StorageEngine.POLARS),
            missing_table_policy=self.storage.missing_table_policy,
        )
        return TargetLineageWriter(cast(RecordFrameTargetWriter, target_writer))

    def client_executor(self) -> ClientCommandExecutor | None:
        """Build the ClickHouse executor, or return ``None`` without a ClickHouse connection."""
        if self.storage.clickhouse is not None:
            return ClickHouseClientExecutor(connection=self.storage.clickhouse)
        return None

    def checkpoint_io(self) -> PolarsCheckpointIO:
        """Build the checkpoint I/O over the temp storage options."""
        return PolarsCheckpointIO(self.storage.checkpoint_storage_options or {})


__all__ = ["PolarsEtlEngine", "PolarsRunBackends"]
