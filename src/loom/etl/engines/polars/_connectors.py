"""The store connectors of the Polars engine."""

from __future__ import annotations

import threading
from collections.abc import Callable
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


class _OnFirstUse[BuiltT]:
    """One object, built by the first caller and shared by every thread."""

    def __init__(self, build: Callable[[], BuiltT]) -> None:
        self._build = build
        self._built: BuiltT | None = None
        self._lock = threading.Lock()

    def get(self) -> BuiltT:
        with self._lock:
            if self._built is None:
                self._built = self._build()
            return self._built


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

    def reader(self) -> SourceReader:
        return self._reader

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
        self._writer = _OnFirstUse(partial(ClickHouseTargetWriter, connection=connection))

    def reader(self) -> SourceReader:
        return self._reader

    def streaming_reader(self) -> StreamingSourceReader:
        return self._reader

    def writer(self) -> TargetWriter:
        return self._writer.get()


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
        self._connection = connection
        self._reader = _OnFirstUse(self._open_reader)

    def reader(self) -> SourceReader:
        return self._reader.get()

    def _open_reader(self) -> MongoSourceReader:
        if self._connection is None:
            return MongoSourceReader()
        client = mongo_island().build_mongo_client(self._connection)
        return MongoSourceReader(client, self._connection.database)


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
        if config is not None:
            aws_island()
        self._config = config
        self._clients = clients
        self._reader = _OnFirstUse(self._open_reader)

    def reader(self) -> SourceReader:
        return self._reader.get()

    def _open_reader(self) -> DynamoDBSourceReader:
        if self._config is None:
            return DynamoDBSourceReader()
        return DynamoDBSourceReader(self._clients.client("dynamodb", self._config))


__all__ = ["ClickHouseConnector", "DeltaConnector", "DynamoDBConnector", "MongoConnector"]
