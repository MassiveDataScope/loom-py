"""Polars ETL engine for ETL runner wiring."""

from __future__ import annotations

from typing import Any, cast

from loom.connections.aws import AwsClients
from loom.connections.mongo import mongo_island
from loom.core.config import ConfigError
from loom.core.connections.mongo import MongoConnection
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.io._registry import WriterRegistry
from loom.etl.io.sources._clickhouse import ClickHouseSourceReader
from loom.etl.io.sources._dynamodb import DynamoDBSourceReader
from loom.etl.io.sources._mongo import MongoSourceReader
from loom.etl.io.targets._clickhouse import ClickHouseClientExecutor, ClickHouseTargetWriter
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import RecordFrameTargetWriter, TargetLineageWriter
from loom.etl.ports.contracts import ClientCommandExecutor, SourceReader, TargetWriter
from loom.etl.runner._engines import EtlEngine
from loom.etl.storage._config import StorageConfig, StorageEngine
from loom.etl.storage._locator import StorageLocator


class PolarsEtlEngine(EtlEngine):
    """Create Polars reader/writer pair from storage config.

    Args:
        clients: The AWS clients the DynamoDB reader takes its client from;
            the provider owns its own when none is given.
    """

    def __init__(self, clients: AwsClients | None = None) -> None:
        self._clients = clients or AwsClients()

    def create_backends(
        self,
        config: StorageConfig,
        spark: Any = None,
    ) -> tuple[SourceReader, TargetWriter]:
        _ = spark
        locator = StorageLocator.from_config(config, StorageEngine.POLARS)
        file_locator = config.to_file_locator()
        mongo_reader = (
            MongoSourceReader(_build_mongo_client(config.mongo), config.mongo.database)
            if config.mongo is not None
            else MongoSourceReader()
        )
        clickhouse_reader = ClickHouseSourceReader(connection=config.clickhouse)
        dynamodb_reader = (
            DynamoDBSourceReader(self._clients.client("dynamodb", config.dynamodb))
            if config.dynamodb is not None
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
            missing_table_policy=config.missing_table_policy,
            file_locator=file_locator,
            audit_config=config.audit,
        )
        writer: TargetWriter
        if config.clickhouse is not None:
            writer = WriterRegistry(
                polars_writer,
                extra={"clickhouse": ClickHouseTargetWriter(connection=config.clickhouse)},
            )
        else:
            writer = polars_writer
        return (polars_reader, writer)

    def create_lineage_writer(
        self,
        config: StorageConfig,
        lineage: LineageConfig,
        spark: Any = None,
    ) -> TargetLineageWriter:
        _ = (config, spark)
        if lineage.database:
            raise ConfigError(
                "observability.lineage.database is only supported "
                "with storage.engine='spark'. "
                "For storage.engine='polars', configure observability.lineage.root."
            )

        target_writer = PolarsTargetWriter(
            StorageLocator.under(lineage.to_table_path()),
            missing_table_policy=config.missing_table_policy,
        )
        return TargetLineageWriter(cast(RecordFrameTargetWriter, target_writer))

    def create_client_executor(
        self,
        config: StorageConfig,
        spark: Any = None,
    ) -> ClientCommandExecutor | None:
        _ = spark
        if config.clickhouse is not None:
            return ClickHouseClientExecutor(connection=config.clickhouse)
        return None


def _build_mongo_client(connection: MongoConnection) -> Any:
    """Build a PyMongo client for the ``storage.mongo`` connection.

    Raises:
        MissingExtraError: When the ``mongo`` extra is not installed.
    """
    return mongo_island().build_mongo_client(connection)


__all__ = ["PolarsEtlEngine"]
