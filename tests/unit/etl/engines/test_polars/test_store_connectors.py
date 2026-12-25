"""Which connector reads and writes each spec, and when a connector opens its client."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.etl.declarative import Format
from loom.etl.declarative.source import FromClickHouse, FromDynamoDB, FromMongo, FromTable
from loom.etl.declarative.target import IntoFile, IntoTable
from loom.etl.declarative.target._clickhouse import IntoClickHouse
from loom.etl.engines._store_connectors import StoreConnectors
from loom.etl.engines.polars._connectors import MongoConnector
from loom.etl.engines.polars._file_reader import PolarsFileReader
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.lineage._records import WriteContext
from loom.etl.ports import StreamingSourceReader
from tests.unit.etl.engines.doubles import StubConnector, lake_reader

from .conftest import RecordingAwsClients, RecordingClickHouse, RecordingMongo, Stores


class TestStoreRouting:
    @pytest.mark.parametrize(
        ("source", "store"),
        [
            pytest.param(FromTable("raw.orders"), "delta", id="table"),
            pytest.param(FromClickHouse("db.orders").unbounded(), "clickhouse", id="clickhouse"),
            pytest.param(FromMongo("orders"), "mongo", id="mongo"),
            pytest.param(FromDynamoDB("orders"), "dynamodb", id="dynamodb"),
        ],
    )
    def test_a_source_is_read_by_the_connector_of_its_store(
        self, stores: Stores, source: Any, store: str
    ) -> None:
        spec = source._to_spec("orders")

        PolarsSourceReader(stores.connectors, PolarsFileReader()).read(spec, "params")

        reads = {name: stub.reads for name, stub in stores.stubs.items() if stub.reads}
        assert reads == {store: [(spec, "params")]}

    @pytest.mark.parametrize(
        ("target", "store"),
        [
            pytest.param(IntoTable("mart.orders").replace(), "delta", id="table"),
            pytest.param(IntoFile("out.csv", format=Format.CSV), "delta", id="file"),
            pytest.param(IntoClickHouse("orders").append(), "clickhouse", id="clickhouse"),
        ],
    )
    def test_a_target_is_written_by_the_connector_of_its_store(
        self, stores: Stores, target: Any, store: str
    ) -> None:
        spec = target._to_spec()

        context = WriteContext(run_id="r1", step="Load", attempt=1)

        stores.connectors.write("frame", spec, "params", streaming=True, write_ctx=context)

        assert stores.stubs[store].writes == [("frame", spec, "params", True, context)]

    def test_a_streaming_read_of_clickhouse_asks_its_client_for_a_stream(
        self, clickhouse: RecordingClickHouse
    ) -> None:
        reader, _ = clickhouse.run_io()
        spec = FromClickHouse("db.orders").unbounded()._to_spec("orders")
        assert isinstance(reader, StreamingSourceReader)

        with pytest.raises(InvalidType, match="to read in streaming mode"):
            reader.read_streaming(spec, None)

    def test_two_connectors_of_one_store_are_refused(self) -> None:
        first, second, third = (StubConnector(name) for name in ("delta", "mongo", "mongo"))

        with pytest.raises(InvalidValue, match="More than one connector for the store: mongo"):
            StoreConnectors(first, second, third)


class TestStoreRefusals:
    def test_a_read_only_store_refuses_to_write(self) -> None:
        connectors = StoreConnectors(MongoConnector(None))
        spec = IntoTable("mart.orders").replace()._to_spec()

        with pytest.raises(InvalidUse, match="The mongo store is read-only."):
            connectors.write("frame", spec, None)

    def test_a_store_that_cannot_stream_is_refused_without_opening_its_client(
        self, tmp_path: Path, aws_clients: RecordingAwsClients
    ) -> None:
        reader = lake_reader(tmp_path, aws_clients.connector())
        spec = FromDynamoDB("orders")._to_spec("orders")

        with pytest.raises(InvalidType, match="does not support streaming"):
            reader.read_streaming(spec, None)

        assert aws_clients.requests == []


class TestClientOnFirstUse:
    def test_the_mongo_client_is_built_once_by_concurrent_first_reads(
        self, mongo: RecordingMongo
    ) -> None:
        reader = mongo.connector().reader
        spec = FromMongo("orders").columns("id")._to_spec("orders")
        before = mongo.opened

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _: reader.read(spec, None), range(4)))

        assert (before, mongo.opened) == (0, 1)

    def test_the_dynamodb_client_is_asked_for_on_the_first_read(
        self, aws_clients: RecordingAwsClients
    ) -> None:
        reader = aws_clients.connector().reader
        spec = FromDynamoDB("orders").columns("id")._to_spec("orders")
        before = list(aws_clients.requests)

        rows = reader.read(spec, None).collect().to_dicts()

        assert (before, rows) == ([], [{"id": "a"}])

    def test_the_clickhouse_client_opens_on_the_first_write_with_rows(
        self, clickhouse: RecordingClickHouse
    ) -> None:
        _, writer = clickhouse.run_io()
        spec: Any = IntoClickHouse("orders").append()._to_spec()
        before = clickhouse.opened

        writer.write(pl.LazyFrame({"id": []}), spec, None)
        after_empty = clickhouse.opened
        writer.write(pl.LazyFrame({"id": [1]}), spec, None)
        writer.write(pl.LazyFrame({"id": [2]}), spec, None)

        assert (before, after_empty, clickhouse.opened) == (0, 0, 1)
