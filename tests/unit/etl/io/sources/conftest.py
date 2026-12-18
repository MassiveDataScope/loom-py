"""Fixtures for exercising the IO plugins against in-memory services."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, datetime
from datetime import time as wall_time
from decimal import Decimal
from typing import Any, NamedTuple

import polars as pl
import pytest
from boto3.dynamodb.types import TypeSerializer
from polars._typing import SchemaDict
from polars.io import plugins

from loom.etl.declarative.source._from_dynamodb import FromDynamoDB
from loom.etl.declarative.source._from_mongo import FromMongo
from loom.etl.io.sources._dynamodb import DynamoDBSourceReader, _ParallelSegmentScanner
from loom.etl.io.sources._mongo import MongoSourceReader
from loom.etl.schema._schema import ColumnSchema, FrameType, LoomDtype
from loom.testing import make
from tests.unit.etl.io.sources._doubles import (
    CONTENTION_TIMEOUT,
    BlockingDynamoDBClient,
    DocumentRead,
    FailedSegmentStart,
    FakeDynamoDBClient,
    FakeMongoClient,
    ObservedBudgetCondition,
    StartupDynamoDBClient,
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
            return () if collection.cursor is None else (collection.cursor.limit_used,)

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
def zero_scan_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    register = plugins.register_io_source

    def register_zero_budget(
        callback: Callable[
            [list[str] | None, pl.Expr | None, int | None, int | None], Iterator[pl.DataFrame]
        ],
        *,
        schema: Callable[[], SchemaDict] | SchemaDict,
        validate_schema: bool = False,
        is_pure: bool = False,
    ) -> pl.LazyFrame:
        def scan_zero_budget(
            columns: list[str] | None,
            predicate: pl.Expr | None,
            _n_rows: int | None,
            batch_size_hint: int | None,
        ) -> Iterator[pl.DataFrame]:
            return callback(columns, predicate, 0, batch_size_hint)

        return register(
            scan_zero_budget, schema=schema, validate_schema=validate_schema, is_pure=is_pure
        )

    monkeypatch.setattr(plugins, "register_io_source", register_zero_budget)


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


@pytest.fixture
def failed_segment_start(monkeypatch: pytest.MonkeyPatch) -> Iterator[FailedSegmentStart]:
    client = StartupDynamoDBClient()
    submitted: list[Future[None]] = []
    error = RuntimeError("Second segment submission failed")
    submit = ThreadPoolExecutor.submit
    executor: ThreadPoolExecutor | None = None

    def fail_second_submission(
        pool: ThreadPoolExecutor, worker: Callable[..., None], *args: object
    ) -> Future[None]:
        nonlocal executor
        if submitted:
            assert client.condition.contended.wait(CONTENTION_TIMEOUT), "First segment did not scan"
            raise error
        executor = pool
        future = submit(pool, worker, *args)
        submitted.append(future)
        return future

    monkeypatch.setattr(ThreadPoolExecutor, "submit", fail_second_submission)
    try:
        yield FailedSegmentStart(client, submitted, error)
    finally:
        with client.condition:
            client.condition.notify_all()
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)


@pytest.fixture(params=["mongo", "dynamo"])
def document_read(request: pytest.FixtureRequest) -> DocumentRead:
    def read_documents(
        rows: list[dict[str, Any]], batch_size: int, *, dtype: FrameType | None = None
    ) -> pl.DataFrame:
        schema = () if dtype is None else (make(ColumnSchema, name="value", dtype=dtype),)
        if request.param == "mongo":
            client = FakeMongoClient({"app": {_TABLE: rows}})
            spec = FromMongo(_TABLE).with_schema(schema).batch_size(batch_size)._to_spec(_TABLE)
            return MongoSourceReader(client, "app").read(spec, None).collect()
        serializer = TypeSerializer()

        def serialize(value: Any) -> Any:
            if isinstance(value, float):
                if value != value:
                    return {"S": "NaN"}
                value = Decimal(str(value))
            elif isinstance(value, (datetime, date, wall_time)):
                value = value.isoformat()
            return serializer.serialize(value)

        items = [{name: serialize(value) for name, value in row.items()} for row in rows]
        dynamo_spec = (
            FromDynamoDB(_TABLE).with_schema(schema).batch_size(batch_size)._to_spec(_TABLE)
        )
        return DynamoDBSourceReader(FakeDynamoDBClient(items)).read(dynamo_spec, None).collect()

    return read_documents


@pytest.fixture
def non_utc_process_timezone(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    try:
        with monkeypatch.context() as environment:
            environment.setenv("TZ", "Etc/GMT+7")
            time.tzset()
            yield
    finally:
        time.tzset()
