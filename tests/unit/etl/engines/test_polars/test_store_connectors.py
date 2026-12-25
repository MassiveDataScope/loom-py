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
from tests.unit.etl.engines.doubles import StubConnector, lake_reader

from .conftest import RecordingAwsClients, RecordingClickHouse, Stores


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

        stores.connectors.of(spec).reader().read(spec, None)

        assert [name for name, stub in stores.stubs.items() if stub.reads] == [store]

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

        stores.connectors.write("frame", spec, "params", streaming=True, write_ctx=None)

        assert stores.stubs[store].writes == [("frame", spec, "params", True, None)]

    def test_two_connectors_of_one_store_are_refused(self) -> None:
        first, second, third = (StubConnector(name) for name in ("delta", "mongo", "mongo"))

        with pytest.raises(InvalidValue, match="More than one connector for the store: mongo"):
            StoreConnectors(first, second, third)


class TestStoreRefusals:
    def test_a_read_only_store_refuses_to_write(self) -> None:
        connector = MongoConnector(None)

        with pytest.raises(InvalidUse, match="The mongo store is read-only."):
            connector.writer()

    def test_a_store_that_cannot_stream_is_never_read_instead(self, tmp_path: Path) -> None:
        mongo = StubConnector("mongo")
        reader = lake_reader(tmp_path, mongo)
        spec = FromMongo("orders")._to_spec("orders")

        with pytest.raises(InvalidType, match="does not support streaming"):
            reader.read_streaming(spec, None)

        assert mongo.reads == []


class TestClientOnFirstUse:
    def test_the_dynamodb_client_is_built_once_by_concurrent_first_reads(
        self, aws_clients: RecordingAwsClients
    ) -> None:
        connector = aws_clients.connector()
        before = list(aws_clients.requests)

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _: connector.reader(), range(4)))

        assert (before, aws_clients.requests) == ([], ["dynamodb"])

    def test_the_clickhouse_client_opens_on_the_first_write(
        self, clickhouse: RecordingClickHouse
    ) -> None:
        writer = clickhouse.run_writer()
        spec: Any = IntoClickHouse("orders").append()._to_spec()
        before = clickhouse.opened

        writer.write(pl.LazyFrame({"id": []}), spec, None)
        writer.write(pl.LazyFrame({"id": []}), spec, None)

        assert (before, clickhouse.opened) == (0, 1)
