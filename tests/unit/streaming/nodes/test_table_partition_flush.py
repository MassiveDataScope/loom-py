"""Each table sink partition writes what it holds when asked, and reports it once."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, cast

import pytest

pytest.importorskip("deltalake")
pytest.importorskip("clickhouse_connect")

from loom.core.async_bridge import AsyncBridge
from loom.core.connections import ClickHouseConnection
from loom.core.errors import InvalidValue
from loom.core.model import LoomStruct
from loom.core.model.redaction import Dsn
from loom.core.observability.observability import Observability
from loom.streaming.core._message import Message, MessageMeta
from loom.streaming.nodes._table import (
    ClickHouseSinkConfig,
    DeltaSinkConfig,
    IntoTable,
    SqlAlchemySinkConfig,
    TableEngine,
    _clickhouse,
    _delta,
    common,
)
from tests.helpers.version_limited_extras import require_bytewax


class _Row(LoomStruct):
    id: int


class _RowWithoutId(LoomStruct):
    name: str


class _Storage:
    """What reached the store, one list of ids per write."""

    def __init__(self) -> None:
        self.writes: list[list[int]] = []
        self.failing = False

    def write(self, ids: list[int]) -> None:
        if self.failing:
            raise ConnectionError("store down")
        self.writes.append(ids)


class _Session:
    def __init__(self, storage: _Storage) -> None:
        self._storage = storage

    async def execute(self, statement: object, rows: list[dict[str, Any]]) -> None:
        self._storage.write([row["id"] for row in rows])

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _SessionManager:
    def __init__(self, storage: _Storage) -> None:
        self._storage = storage

    @asynccontextmanager
    async def session(self) -> AsyncIterator[_Session]:
        yield _Session(self._storage)


class _ClickHouseClient:
    def __init__(self, storage: _Storage) -> None:
        self._storage = storage

    def insert(self, table: str, columns: list[list[Any]], **kwargs: Any) -> None:
        self._storage.write(list(columns[0]))

    def close(self) -> None:
        return None


@dataclass
class _Sink:
    storage: _Storage
    partition: Any

    def write(self, *ids: int) -> int:
        return int(self.partition.write_batch([_Row(id=i) for i in ids]))


def _sqlalchemy_config(extra: dict[str, Any]) -> SqlAlchemySinkConfig:
    return SqlAlchemySinkConfig.from_config({"table": "t", **extra}, default_table="t")


def _delta_config(extra: dict[str, Any]) -> DeltaSinkConfig:
    return DeltaSinkConfig.from_config({"uri": "s3://lake/t", **extra}, default_table="t")


def _clickhouse_config(extra: dict[str, Any]) -> ClickHouseSinkConfig:
    return ClickHouseSinkConfig.from_config(
        extra,
        default_table="t",
        connection=ClickHouseConnection(url=Dsn("clickhouse://h/db")),
    )


_CONFIGS = {
    TableEngine.SQLALCHEMY: _sqlalchemy_config,
    TableEngine.DELTA: _delta_config,
    TableEngine.CLICKHOUSE: _clickhouse_config,
}


@pytest.fixture(params=list(TableEngine))
def engine(request: pytest.FixtureRequest) -> TableEngine:
    return TableEngine(request.param)


@pytest.fixture
def bridge() -> Iterator[AsyncBridge]:
    bridge = AsyncBridge()
    yield bridge
    bridge.shutdown()


@pytest.fixture
def sink_with(
    engine: TableEngine, bridge: AsyncBridge, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Any]:
    storage = _Storage()
    partitions: list[Any] = []
    monkeypatch.setattr(
        _delta,
        "write_deltalake",
        lambda uri, reader, **kwargs: storage.write(reader.read_all().column("id").to_pylist()),
    )
    monkeypatch.setattr(
        _clickhouse, "build_clickhouse_client", lambda connection: _ClickHouseClient(storage)
    )

    def build(**settings: Any) -> _Sink:
        partition = IntoTable(payload=_Row, table="t", engine=engine).build_partition(
            _CONFIGS[engine](settings),
            bridge=bridge,
            session_manager=_SessionManager(storage),
        )
        partitions.append(partition)
        return _Sink(storage, partition)

    yield build
    for partition in partitions:
        partition.close()


class TestTablePartitionFlush:
    def test_flush_writes_what_is_below_every_threshold(self, sink_with: Any) -> None:
        sink = sink_with()
        assert sink.write(1, 2, 3) == 0

        assert sink.partition.flush() == 3
        assert sink.storage.writes == [[1, 2, 3]]

    def test_flush_with_nothing_buffered_writes_nothing(self, sink_with: Any) -> None:
        sink = sink_with()

        assert sink.partition.flush() == 0
        assert sink.storage.writes == []

    def test_close_writes_nothing(self, sink_with: Any) -> None:
        sink = sink_with()
        sink.write(1, 2)

        sink.partition.close()
        sink.partition.close()

        assert sink.storage.writes == []

    def test_durable_counts_follow_arrival_order_across_a_flush(self, sink_with: Any) -> None:
        sink = sink_with(buffer_max_records=2)

        assert sink.write(1, 2, 3) == 2
        assert sink.partition.flush() == 1
        assert sink.write(4) == 0
        assert sink.write(5) == 2
        assert sink.storage.writes == [[1, 2], [3], [4, 5]]

    def test_an_empty_batch_writes_once_the_age_threshold_is_reached(
        self, sink_with: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = [100.0]
        monkeypatch.setattr(common, "monotonic", lambda: now[0])
        sink = sink_with(buffer_max_age_s=10)
        sink.write(1)
        now[0] = 109.9

        assert sink.write() == 0
        now[0] = 110.0
        assert sink.write() == 1
        assert sink.storage.writes == [[1]]

    def test_the_bytes_threshold_writes_without_a_flush(self, sink_with: Any) -> None:
        sink = sink_with(buffer_max_bytes=0)

        assert sink.write(1) == 1

    def test_a_failed_flush_raises(self, sink_with: Any) -> None:
        sink = sink_with()
        sink.write(1)
        sink.storage.failing = True

        with pytest.raises(ConnectionError, match="store down"):
            sink.partition.flush()

    def test_a_failed_flush_leaves_nothing_for_the_next_one(self, sink_with: Any) -> None:
        sink = sink_with()
        sink.write(1, 2)
        sink.storage.failing = True
        with pytest.raises(ConnectionError, match="store down"):
            sink.partition.flush()
        sink.storage.failing = False

        assert sink.partition.flush() == 0
        assert sink.storage.writes == []


class _Tracker:
    def __init__(self) -> None:
        self.completed: list[int] = []

    def complete(self, topic: str, partition: int, offset: int) -> None:
        self.completed.append(offset)


def _message(payload: LoomStruct, offset: int) -> Message[Any]:
    meta = MessageMeta(message_id=str(offset), topic="rows", partition=0, offset=offset)
    return Message(payload=payload, meta=meta)


@pytest.fixture
def handled(sink_with: Any) -> tuple[Any, _Storage, _Tracker]:
    """The table partition as the Bytewax adapter drives it."""
    require_bytewax()
    from loom.streaming.runtime.handlers.storage import _StorageSinkPartition

    sink, tracker = sink_with(), _Tracker()
    adapter = _StorageSinkPartition(
        sink.partition,
        node_name="t",
        flow_name="rows",
        flow_run_id="run-1",
        observer=Observability.noop(),
        commit_tracker=cast(Any, tracker),
    )
    return adapter, sink.storage, tracker


class TestTableSinkClose:
    def test_a_clean_close_writes_the_pending_rows_once_and_completes_them(
        self, handled: tuple[Any, _Storage, _Tracker]
    ) -> None:
        adapter, storage, tracker = handled
        adapter.write_batch([_message(_Row(id=1), 0), _message(_Row(id=2), 1)])

        adapter.close()

        assert storage.writes == [[1, 2]]
        assert tracker.completed == [0, 1]

    def test_after_a_row_that_fails_to_convert_close_writes_nothing(
        self, handled: tuple[Any, _Storage, _Tracker]
    ) -> None:
        adapter, storage, tracker = handled
        batch = [_message(_Row(id=1), 0), _message(_RowWithoutId(name="x"), 1)]
        with pytest.raises(AttributeError, match="id"):
            adapter.write_batch(batch)

        adapter.close()

        assert storage.writes == []
        assert tracker.completed == []


class TestDeltaMode:
    def test_a_mode_that_skips_writes_is_refused(self) -> None:
        with pytest.raises(InvalidValue, match="Invalid Delta write mode"):
            _delta_config({"mode": "ignore"})


class TestSqlAlchemyChunkSize:
    @pytest.mark.parametrize("chunk_size", [0, -1])
    def test_a_size_that_writes_no_row_is_refused(self, chunk_size: int) -> None:
        with pytest.raises(InvalidValue, match="chunk_size of 1 or more"):
            SqlAlchemySinkConfig.from_config(
                {"url": "sqlite://", "chunk_size": chunk_size}, default_table="rows"
            )


class TestFlushOnShutdownSetting:
    def test_a_sink_config_that_sets_it_is_refused(self, engine: TableEngine) -> None:
        with pytest.raises(InvalidValue, match="unknown key 'flush_on_shutdown'"):
            _CONFIGS[engine]({"flush_on_shutdown": False})
