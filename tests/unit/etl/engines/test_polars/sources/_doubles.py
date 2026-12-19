"""In-memory database driver doubles for the source readers."""

from __future__ import annotations

import time
from collections.abc import ItemsView
from concurrent.futures import Future
from threading import Condition, Event, Lock
from typing import Any, NamedTuple, Protocol

import polars as pl
from typing_extensions import override

from loom.etl.schema._schema import FrameType


class FakeDynamoDBClient:
    """Fake low-level client — returns canned AttributeValue pages.

    Honors ``Limit``, ``ExclusiveStartKey``, ``Segment``/``TotalSegments`` and
    records every ``scan()`` kwargs.  It does not evaluate filter expressions.
    """

    def __init__(self, items: list[dict[str, Any]], page_delay_s: float = 0.0) -> None:
        self._items = items
        self._page_delay_s = page_delay_s
        self.scan_calls: list[dict[str, Any]] = []

    def scan(self, **kwargs: Any) -> dict[str, Any]:
        self.scan_calls.append(dict(kwargs))
        time.sleep(self._page_delay_s)
        total = kwargs.get("TotalSegments")
        items = self._items if total is None else self._items[kwargs["Segment"] :: total]
        start_key = kwargs.get("ExclusiveStartKey")
        start = start_key["__index__"] if start_key is not None else 0
        limit = kwargs.get("Limit", len(items))
        page = items[start : start + limit]
        response: dict[str, Any] = {"Items": page}
        if start + len(page) < len(items):
            response["LastEvaluatedKey"] = {"__index__": start + len(page)}
        return response


CONTENTION_TIMEOUT = 5


class ObservedBudgetCondition(Condition):
    """Expose entry to and notification of an actual condition wait."""

    def __init__(self) -> None:
        super().__init__()
        self.contended = Event()
        self.woken = Event()

    @override
    def wait(self, timeout: float | None = None) -> bool:
        self.contended.set()
        notified = super().wait(timeout)
        if notified:
            self.woken.set()
        return notified


class BlockingDynamoDBClient:
    """Hold scans open until the test releases them."""

    def __init__(self, contended: Event) -> None:
        self._contended = contended
        self._lock = Lock()
        self.started = Event()
        self.release = Event()
        self.request_limits: list[int] = []

    def scan(self, **kwargs: Any) -> dict[str, Any]:
        with self._lock:
            self.request_limits.append(kwargs["Limit"])
            if len(self.request_limits) == 2:
                self._contended.set()
        self.started.set()
        if not self.release.wait(2 * CONTENTION_TIMEOUT):
            raise TimeoutError("Test did not release the pending scan")
        return {"Items": [{"id": {"N": "1"}}]}


class StartupDynamoDBClient:
    """Keep the first page in flight until the shutdown notification."""

    def __init__(self) -> None:
        self.condition = ObservedBudgetCondition()
        self.calls = 0

    def scan(self, **kwargs: object) -> dict[str, Any]:
        self.calls += 1
        if "ExclusiveStartKey" in kwargs:
            return {}
        with self.condition:
            self.condition.wait(2 * CONTENTION_TIMEOUT)
        return {"LastEvaluatedKey": {"id": {"N": "1"}}}


class FailedSegmentStart(NamedTuple):
    """Expose the driver and the one segment submitted before startup failed."""

    client: StartupDynamoDBClient
    submitted: list[Future[None]]
    error: RuntimeError


class ObservedSchema(dict[str, pl.DataType]):
    """Count enumerations of declared schema fields."""

    def __init__(self, schema: dict[str, pl.DataType]) -> None:
        super().__init__(schema)
        self.plan_reads = 0

    @override
    def items(self) -> ItemsView[str, pl.DataType]:
        self.plan_reads += 1
        return super().items()


class _FakeCursor:
    def __init__(self, docs: list[dict]) -> None:
        self._docs = list(docs)
        self.filter_used: dict = {}
        self.projection_used: dict | None = None
        self.batch_size_used: int | None = None
        self.limit_used: int | None = None

    def limit(self, n: int) -> _FakeCursor:
        self.limit_used = n
        return self

    def close(self) -> None:
        # no real connection to close in the fake cursor
        pass

    def __iter__(self):
        docs = self._docs[: self.limit_used] if self.limit_used else self._docs
        return iter(docs)


class _FakeCollection:
    def __init__(
        self, docs: list[dict], name: str = "fake", database: object | None = None
    ) -> None:
        self._docs = docs
        self.cursor: _FakeCursor | None = None
        self.name = name
        self.database = database

    def find(
        self,
        filter: dict | None = None,
        projection: dict | None = None,
        batch_size: int = 100,
    ) -> _FakeCursor:
        cursor = _FakeCursor(self._docs)
        cursor.filter_used = filter or {}
        cursor.projection_used = projection
        cursor.batch_size_used = batch_size
        self.cursor = cursor
        return cursor


class _FakeDatabase:
    def __init__(self, collections: dict[str, list[dict]], name: str = "fakedb") -> None:
        self._cols = collections
        self.collections: dict[str, _FakeCollection] = {}
        self.name = name

    def __getitem__(self, name: str) -> _FakeCollection:
        if name not in self.collections:
            self.collections[name] = _FakeCollection(
                self._cols.get(name, []), name=name, database=self
            )
        return self.collections[name]


class FakeMongoClient:
    def __init__(self, dbs: dict[str, dict[str, list[dict]]]) -> None:
        self._dbs = dbs
        self.databases: dict[str, _FakeDatabase] = {}
        self.closed = False

    def __getitem__(self, db_name: str) -> _FakeDatabase:
        if db_name not in self.databases:
            self.databases[db_name] = _FakeDatabase(self._dbs.get(db_name, {}))
        return self.databases[db_name]

    def close(self) -> None:
        self.closed = True


class DocumentRead(Protocol):
    """Read documents through either source with an optional scalar or nested dtype."""

    def __call__(
        self,
        rows: list[dict[str, Any]],
        batch_size: int,
        schema: dict[str, FrameType] | None = None,
    ) -> pl.LazyFrame: ...
