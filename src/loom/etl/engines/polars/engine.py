"""Polars ETL engine for ETL runner wiring."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, ClassVar, cast

from loom.connections.aws import AwsClients
from loom.core.stores.catalog import MONGO_BACKEND, SQLALCHEMY_BACKEND
from loom.etl.engines._store_connectors import StoreConnectors
from loom.etl.engines.polars._connectors import (
    ClickHouseConnector,
    DeltaConnector,
    DynamoDBConnector,
    MongoConnector,
)
from loom.etl.engines.polars._file_reader import PolarsFileReader
from loom.etl.engines.polars._postgres_connector import PostgresConnector
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.engines.polars._table_reader import PolarsTableReader
from loom.etl.engines.polars._temp import PolarsTempIO
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.engines.polars.targets._clickhouse import ClickHouseClientExecutor
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import RecordFrameTargetWriter, TargetLineageWriter
from loom.etl.ports import (
    ClientCommandExecutor,
    ETLEngine,
    RunBackends,
    SourceReader,
    StoreConnector,
    TargetWriter,
)
from loom.etl.storage._config import StorageConfig, StorageEngine
from loom.etl.storage._locator import StorageLocator


class PolarsETLEngine(ETLEngine):
    """The Polars engine of the ``loom.etl.engines`` entry point group.

    Args:
        clients: The AWS clients the DynamoDB connector takes its client from;
            the provider owns its own when none is given.
    """

    store_connectors: ClassVar[Mapping[str, type[StoreConnector]]] = MappingProxyType(
        {SQLALCHEMY_BACKEND: PostgresConnector, MONGO_BACKEND: MongoConnector}
    )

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
        clients: The AWS clients the DynamoDB connector takes its client from.
    """

    storage: StorageConfig
    clients: AwsClients

    def io(
        self, routed: Mapping[str, StoreConnector] = MappingProxyType({})
    ) -> tuple[SourceReader, TargetWriter]:
        """Build the Polars reader and the store connectors, which write every target.

        Args:
            routed: Connector of each table routed to a store, by logical table name.

        Raises:
            MissingExtraError: A store is configured and its extra is not installed.
        """
        storage = self.storage
        locator = StorageLocator.from_config(storage, StorageEngine.POLARS)
        file_locator = storage.to_file_locator()
        lake_writer = PolarsTargetWriter(
            locator,
            missing_table_policy=storage.missing_table_policy,
            file_locator=file_locator,
            audit_config=storage.audit,
        )
        connectors = self.connectors(
            DeltaConnector(PolarsTableReader(locator), lake_writer), routed
        )
        return (PolarsSourceReader(connectors, PolarsFileReader(file_locator)), connectors)

    def connectors(
        self,
        lake: StoreConnector,
        routed: Mapping[str, StoreConnector] = MappingProxyType({}),
    ) -> StoreConnectors:
        """Register the stores of the run beside the *lake* connector."""
        return StoreConnectors(
            lake,
            ClickHouseConnector(self.storage.clickhouse),
            MongoConnector(self.storage.mongo),
            DynamoDBConnector(self.storage.dynamodb, self.clients),
            routed=routed,
        )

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

    def temp_io(self) -> PolarsTempIO:
        """Build the temp I/O over the temp storage options."""
        return PolarsTempIO(self.storage.temp_storage_options or {})


__all__ = ["PolarsETLEngine", "PolarsRunBackends"]
