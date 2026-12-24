"""Fixtures for exercising the IO plugins against in-memory services."""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, datetime
from datetime import time as wall_time
from decimal import Decimal
from threading import Event
from typing import Any, NamedTuple

import polars as pl
import pytest
from boto3.dynamodb.types import TypeSerializer
from polars._typing import SchemaDict
from polars.io import plugins

from loom.etl.declarative.source._from_dynamodb import FromDynamoDB
from loom.etl.declarative.source._from_mongo import FromMongo
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, MongoSourceSpec
from loom.etl.engines.polars.sources._dynamodb import DynamoDBSourceReader, _ParallelSegmentScanner
from loom.etl.engines.polars.sources._mongo import MongoSourceReader
from loom.etl.event import ETLEvent, ETLKey, SchemaDrift
from loom.etl.schema._schema import ColumnSchema, FrameType, LoomDtype
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.engines.test_polars.sources._doubles import (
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


class _ReadCompletion(logging.Handler):
    """Sets ``logged`` while every read a source started has logged its end."""

    def __init__(self) -> None:
        super().__init__()
        self.logged = Event()
        self._open_reads = 0

    def emit(self, record: logging.LogRecord) -> None:
        match record.getMessage():
            case ETLEvent.SOURCE_QUERY_STARTED:
                self._open_reads += 1
                self.logged.clear()
            case ETLEvent.SOURCE_READ_COMPLETED:
                self._open_reads -= 1
                if self._open_reads <= 0:
                    self.logged.set()


@pytest.fixture
def read_completed(caplog: pytest.LogCaptureFixture) -> Iterator[Event]:
    """Set once ``caplog`` holds the end of every read; an engine may close one late.

    The test ends when its reads do, so none logs its end in the next test.
    """
    completion = _ReadCompletion()
    root = logging.getLogger()
    root.addHandler(completion)
    yield completion.logged
    assert completion.logged.wait(CONTENTION_TIMEOUT)
    root.removeHandler(completion)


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
def document_read(request: pytest.FixtureRequest, caplog: pytest.LogCaptureFixture) -> DocumentRead:
    caplog.set_level(logging.INFO)

    def read_documents(
        rows: list[dict[str, Any]], batch_size: int, schema: dict[str, FrameType] | None = None
    ) -> pl.LazyFrame:
        columns = tuple(
            make(ColumnSchema, name=name, dtype=dtype) for name, dtype in (schema or {}).items()
        )
        if request.param == "mongo":
            client = FakeMongoClient({"app": {_TABLE: rows}})
            spec = FromMongo(_TABLE).with_schema(columns).batch_size(batch_size)._to_spec(_TABLE)
            return MongoSourceReader(client, "app").read(spec, None)
        serializer = TypeSerializer()

        def serialize(value: Any) -> Any:
            if isinstance(value, float):
                if math.isnan(value):
                    return {"S": "NaN"}
                value = Decimal(str(value))
            elif isinstance(value, (datetime, date, wall_time)):
                value = value.isoformat()
            return serializer.serialize(value)

        items = [{name: serialize(value) for name, value in row.items()} for row in rows]
        source = FromDynamoDB(_TABLE).with_schema(columns).batch_size(batch_size)
        return DynamoDBSourceReader(FakeDynamoDBClient(items)).read(source._to_spec(_TABLE), None)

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


@pytest.fixture(params=["mongo", "dynamo", "dynamo-parallel"])
def projected_document_read(request: pytest.FixtureRequest) -> Callable[..., pl.LazyFrame]:
    def read(
        rows: list[dict[str, Any]],
        names: tuple[str, ...],
        schema: tuple[ColumnSchema, ...] = (),
        mode: str = "ignore",
    ) -> pl.LazyFrame:
        if request.param == "mongo":
            source = FromMongo(_TABLE).columns(*names).with_schema(schema).on_extra_fields(mode)
            client = FakeMongoClient({"app": {_TABLE: rows}})
            return MongoSourceReader(client, "app").read(source._to_spec(_TABLE), None)

        source = FromDynamoDB(_TABLE).columns(*names).with_schema(schema).on_extra_fields(mode)
        if request.param == "dynamo-parallel":
            source = source.parallel_scan(2)
        serializer = TypeSerializer()
        items = [{name: serializer.serialize(value) for name, value in row.items()} for row in rows]
        return DynamoDBSourceReader(FakeDynamoDBClient(items)).read(source._to_spec(_TABLE), None)

    return read


@pytest.fixture
def dynamodb_reader() -> Callable[..., tuple[DynamoDBSourceReader, FakeDynamoDBClient]]:
    def build(
        items: list[dict[str, Any]], *, page_delay_s: float = 0.0
    ) -> tuple[DynamoDBSourceReader, FakeDynamoDBClient]:
        client = FakeDynamoDBClient(items, page_delay_s=page_delay_s)
        return DynamoDBSourceReader(client), client

    return build


@pytest.fixture
def dynamodb_spec() -> Callable[..., DynamoDBSourceSpec]:
    def build(**kwargs: Any) -> DynamoDBSourceSpec:
        return make(DynamoDBSourceSpec, alias="order_source", table="orders", **kwargs)

    return build


@pytest.fixture
def numbered_dynamo_items() -> Callable[[int], list[dict[str, Any]]]:
    def build(n: int) -> list[dict[str, Any]]:
        return [{"pk": {"S": f"id{i}"}, "n": {"N": str(i)}} for i in range(n)]

    return build


@pytest.fixture
def mongo_reader() -> Callable[..., tuple[MongoSourceReader, FakeMongoClient]]:
    def build(
        docs: list[dict[str, Any]], *, db: str = "app", collection: str = "orders"
    ) -> tuple[MongoSourceReader, FakeMongoClient]:
        client = FakeMongoClient({db: {collection: docs}})
        return MongoSourceReader(client, db), client

    return build


@pytest.fixture
def mongo_spec() -> Callable[..., MongoSourceSpec]:
    def build(*, collection: str = "orders", **kwargs: Any) -> MongoSourceSpec:
        return make(MongoSourceSpec, alias="document_source", collection=collection, **kwargs)

    return build


@pytest.fixture
def logged_columns(caplog: pytest.LogCaptureFixture) -> Callable[[ETLEvent], list[str]]:
    def columns(event: ETLEvent) -> list[str]:
        return [
            name for fields in CapturedLog(caplog).named(event) for name in fields[ETLKey.COLUMNS]
        ]

    return columns


@pytest.fixture
def drifted_columns(caplog: pytest.LogCaptureFixture) -> Callable[[SchemaDrift], list[str]]:
    def columns(drift: SchemaDrift) -> list[str]:
        return [
            name
            for fields in CapturedLog(caplog).named(ETLEvent.SOURCE_SCHEMA_DRIFTED)
            if fields[ETLKey.DRIFT] == drift
            for name in fields[ETLKey.COLUMNS]
        ]

    return columns


@pytest.fixture
def read_mongo(
    mongo_reader: Callable[..., tuple[MongoSourceReader, FakeMongoClient]],
    mongo_spec: Callable[..., MongoSourceSpec],
) -> Callable[..., pl.LazyFrame]:
    def read(
        docs: list[dict[str, Any]], *, collection: str = "orders", **options: Any
    ) -> pl.LazyFrame:
        reader, _ = mongo_reader(docs, collection=collection)
        return reader.read(mongo_spec(collection=collection, **options), None)

    return read
