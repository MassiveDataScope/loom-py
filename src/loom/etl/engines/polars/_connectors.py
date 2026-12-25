"""The store connectors of the Polars engine."""

from __future__ import annotations

from functools import partial

from loom.connections.aws import AwsClients, aws_island
from loom.connections.clickhouse import clickhouse_island
from loom.connections.mongo import mongo_island
from loom.core.connections import AwsClientConfig, ClickHouseConnection, MongoConnection
from loom.etl.declarative.source import SourceKind
from loom.etl.engines.polars.sources._clickhouse import ClickHouseSourceReader
from loom.etl.engines.polars.sources._dynamodb import DynamoDBSourceReader
from loom.etl.engines.polars.sources._mongo import MongoSourceReader
from loom.etl.engines.polars.targets._clickhouse import ClickHouseTargetWriter
from loom.etl.ports import SourceReader, StoreConnector, StreamingSourceReader, TargetWriter


class DeltaConnector(StoreConnector):
    """The lake: Delta tables and the writer of every target that names no store.

    Args:
        reader: Reader of the Delta tables.
        writer: Writer of the lake targets.
    """

    backend = "delta"

    def __init__(self, reader: SourceReader, writer: TargetWriter) -> None:
        self._reader = reader
        self._writer = writer

    @property
    def reader(self) -> SourceReader:
        return self._reader

    @property
    def writer(self) -> TargetWriter:
        return self._writer


class ClickHouseConnector(StoreConnector):
    """ClickHouse sources and targets.

    Args:
        connection: The ``storage.clickhouse`` connection, when configured.

    Raises:
        MissingExtraError: When *connection* is given without the ``clickhouse`` extra.
    """

    backend = SourceKind.CLICKHOUSE

    def __init__(self, connection: ClickHouseConnection | None) -> None:
        if connection is not None:
            clickhouse_island()
        self._reader = ClickHouseSourceReader(connection=connection)
        self._writer = ClickHouseTargetWriter(connection=connection)

    @property
    def reader(self) -> SourceReader:
        return self._reader

    @property
    def streaming_reader(self) -> StreamingSourceReader:
        return self._reader

    @property
    def writer(self) -> TargetWriter:
        return self._writer


class MongoConnector(StoreConnector):
    """MongoDB sources.

    Args:
        connection: The ``storage.mongo`` connection, when configured.

    Raises:
        MissingExtraError: When *connection* is given without the ``mongo`` extra.
    """

    backend = SourceKind.MONGO

    def __init__(self, connection: MongoConnection | None) -> None:
        if connection is not None:
            mongo_island()
        self._reader = MongoSourceReader(connection=connection)

    @property
    def reader(self) -> SourceReader:
        return self._reader


class DynamoDBConnector(StoreConnector):
    """DynamoDB sources.

    Args:
        config: The ``storage.dynamodb`` client settings, when configured.
        clients: The AWS clients the reader takes its client from.

    Raises:
        MissingExtraError: When *config* is given without the ``aws`` extra.
    """

    backend = SourceKind.DYNAMODB

    def __init__(self, config: AwsClientConfig | None, clients: AwsClients) -> None:
        open_client = None
        if config is not None:
            aws_island()
            open_client = partial(clients.client, "dynamodb", config)
        self._reader = DynamoDBSourceReader(open_client=open_client)

    @property
    def reader(self) -> SourceReader:
        return self._reader


__all__ = ["ClickHouseConnector", "DeltaConnector", "DynamoDBConnector", "MongoConnector"]
