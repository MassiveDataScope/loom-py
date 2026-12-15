"""Fixtures for exercising the IO plugins against in-memory services."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple

import polars as pl
import pytest
from boto3.dynamodb.types import TypeSerializer

from loom.etl.declarative.source._from_dynamodb import FromDynamoDB
from loom.etl.declarative.source._from_mongo import FromMongo
from loom.etl.io.sources._dynamodb import DynamoDBSourceReader, _ParallelSegmentScanner
from loom.etl.io.sources._mongo import MongoSourceReader
from loom.etl.schema._schema import ColumnSchema, LoomDtype
from loom.testing import make
from tests.unit.etl.io.sources._doubles import (
    CONTENTION_TIMEOUT,
    BlockingDynamoDBClient,
    FakeDynamoDBClient,
    FakeMongoClient,
    ObservedBudgetCondition,
)

_BATCH_SIZE = 3
_TABLE = "orders"


class SourceScan(NamedTuple):
    """Expose the reader and the requests' limits to the scan contract."""

    read: Callable[[int | None], pl.LazyFrame]
    request_limits: Callable[[], tuple[int | None, ...]]
    unlimited_page_limit: int | None


@pytest.fixture
def scan(request: pytest.FixtureRequest) -> SourceScan:
    rows = [
        {"id": 1, "status": "closed", "amount": 50},
        {"id": 2, "status": "closed", "amount": 40},
        {"id": 3, "status": "closed", "amount": 30},
        {"id": 4, "status": "open", "amount": 20},
        {"id": 5, "status": "open", "amount": 10},
        {"id": 6, "status": "open", "amount": 60},
    ]
    schema = (
        make(ColumnSchema, name="id", dtype=LoomDtype.INT64),
        make(ColumnSchema, name="status", dtype=LoomDtype.UTF8),
        make(ColumnSchema, name="amount", dtype=LoomDtype.INT64),
    )
    if request.param == "mongo":
        client = FakeMongoClient({"app": {_TABLE: rows}})
        reader = MongoSourceReader(client, "app")
        collection = client["app"][_TABLE]

        mongo_source = FromMongo(_TABLE).with_schema(schema).batch_size(_BATCH_SIZE)

        def read_mongo(limit: int | None) -> pl.LazyFrame:
            declaration = mongo_source if limit is None else mongo_source.limit(limit)
            return reader.read(declaration._to_spec(_TABLE), None)

        def cursor_limits() -> tuple[int | None, ...]:
            assert collection.cursor is not None
            return (collection.cursor.limit_used,)

        return SourceScan(read_mongo, cursor_limits, None)

    serializer = TypeSerializer()
    dynamo_client = FakeDynamoDBClient(
        [{name: serializer.serialize(value) for name, value in row.items()} for row in rows]
    )
    dynamo_reader = DynamoDBSourceReader(dynamo_client)

    source = FromDynamoDB(_TABLE).with_schema(schema).batch_size(_BATCH_SIZE)

    def read_dynamo(limit: int | None) -> pl.LazyFrame:
        dynamo_client.scan_calls.clear()
        declaration = source if limit is None else source.limit(limit)
        return dynamo_reader.read(declaration._to_spec(_TABLE), None)

    def scan_limits() -> tuple[int | None, ...]:
        return tuple(call["Limit"] for call in dynamo_client.scan_calls)

    return SourceScan(read_dynamo, scan_limits, _BATCH_SIZE)


@pytest.fixture
def segmented_scan() -> SourceScan:
    items = [{"id": {"N": n}} for n in ("1", "1", "2", "2", "3", "3")]
    client = FakeDynamoDBClient(items)
    reader = DynamoDBSourceReader(client)
    schema = (make(ColumnSchema, name="id", dtype=LoomDtype.INT64),)
    source = FromDynamoDB(_TABLE).with_schema(schema).batch_size(10).parallel_scan(2)

    def read(limit: int | None) -> pl.LazyFrame:
        declaration = source if limit is None else source.limit(limit)
        return reader.read(declaration._to_spec(_TABLE), None)

    def scan_limits() -> tuple[int | None, ...]:
        return tuple(call["Limit"] for call in client.scan_calls)

    return SourceScan(read, scan_limits, 10)


class SegmentContention(NamedTuple):
    scanner: _ParallelSegmentScanner
    client: BlockingDynamoDBClient
    condition: ObservedBudgetCondition
    closer: ThreadPoolExecutor


@pytest.fixture
def segment_contention() -> Iterator[SegmentContention]:
    condition = ObservedBudgetCondition()
    client = BlockingDynamoDBClient(condition.contended)
    scanner = _ParallelSegmentScanner(
        client, {"Limit": 10}, total_segments=2, budget=1, budget_changed=condition
    )
    with ThreadPoolExecutor(max_workers=1) as closer:
        try:
            assert client.started.wait(CONTENTION_TIMEOUT), "First segment did not scan"
            assert condition.contended.wait(CONTENTION_TIMEOUT), "Second segment did not contend"
            yield SegmentContention(scanner, client, condition, closer)
        finally:
            client.release.set()
            closer.submit(scanner.close).result(timeout=CONTENTION_TIMEOUT)
