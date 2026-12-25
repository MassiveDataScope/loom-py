"""Fixtures for ETL Polars integration tests.

Requires ``polars>=2.2`` and ``deltalake>=0.25`` to be installed.
The entire package is skipped automatically when either is absent.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

# Skip the entire module when polars / deltalake are not installed.
pytest.importorskip("polars")
pytest.importorskip("deltalake")

import polars as pl  # noqa: E402 — import after importorskip guard
from deltalake import write_deltalake  # noqa: E402

from loom.connections.aws import AwsClients  # noqa: E402
from loom.core.connections import (  # noqa: E402
    AwsClientConfig,
    ClickHouseConnection,
    MongoConnection,
)
from loom.core.model.redaction import Dsn  # noqa: E402
from loom.etl.declarative.expr._refs import TableRef  # noqa: E402
from loom.etl.declarative.source import JsonColumnSpec, SourceSpec  # noqa: E402
from loom.etl.declarative.target import TargetSpec  # noqa: E402
from loom.etl.declarative.target._table import ReplaceSpec  # noqa: E402
from loom.etl.engines._store_connectors import StoreConnectors  # noqa: E402
from loom.etl.engines.polars._connectors import (  # noqa: E402
    DynamoDBConnector,
    MongoConnector,
)
from loom.etl.engines.polars._declared_read import PolarsDeclaredRead  # noqa: E402
from loom.etl.engines.polars._writer import PolarsTargetWriter  # noqa: E402
from loom.etl.engines.polars.engine import PolarsETLEngine  # noqa: E402
from loom.etl.ports import SourceReader, TargetWriter  # noqa: E402
from loom.etl.schema import FrameType, JsonMismatch  # noqa: E402
from loom.etl.schema._schema import ColumnSchema  # noqa: E402
from loom.etl.storage._config import (  # noqa: E402
    MissingTablePolicy,
    StorageConfig,
    StorageDefaults,
    TablePathConfig,
)
from loom.etl.testing import InMemoryCatalog  # noqa: E402
from loom.testing import make  # noqa: E402
from tests.unit.etl.engines.doubles import LakeFolder, StubConnector  # noqa: E402
from tests.unit.etl.engines.stored_polars_types import polars_to_frame_type  # noqa: E402
from tests.unit.etl.engines.test_polars.sources._doubles import (  # noqa: E402
    FakeDynamoDBClient,
    FakeMongoClient,
)


@pytest.fixture
def delta_root(lake_folder: LakeFolder) -> Path:
    """The root directory of the lake of the test."""
    return lake_folder.root


@pytest.fixture
def creating_writer(lake_folder: LakeFolder) -> PolarsTargetWriter:
    """A writer that creates the tables missing from the lake of the test."""
    return lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)


@pytest.fixture
def dealers(lake_folder: LakeFolder) -> Path:
    """The path of ``silver.dim_dealer``, stored with two dealers."""
    return lake_folder.seed("silver.dim_dealer", pl.DataFrame({"id": [1, 2], "name": ["a", "b"]}))


@pytest.fixture
def delta_catalog() -> InMemoryCatalog:
    """Fresh in-memory catalog for each test."""
    return InMemoryCatalog()


@pytest.fixture
def seed_table(
    lake_folder: LakeFolder,
    delta_catalog: InMemoryCatalog,
) -> Callable[[str | TableRef, pl.DataFrame], Path]:
    """Factory fixture that writes a :class:`polars.DataFrame` as a real
    Delta table and registers its schema in the catalog.

    Returns:
        ``seed(ref, data) -> Path`` — call once per source table needed
        by the test.  ``ref`` accepts either a dotted string like
        ``"raw.orders"`` or a :class:`~loom.etl.declarative.expr.TableRef`.
    """

    def _seed(ref: str | TableRef, data: pl.DataFrame) -> Path:
        table_ref = TableRef(ref) if isinstance(ref, str) else ref
        path = lake_folder.seed(table_ref.ref, data)
        schema = tuple(
            make(ColumnSchema, name=col, dtype=polars_to_frame_type(dt))
            for col, dt in zip(data.columns, data.dtypes, strict=True)
        )
        delta_catalog.update_schema(table_ref, schema)
        return path

    return _seed


class MinimalPolarsSourceReader:
    """Minimal :class:`~loom.etl._io.SourceReader` backed by ``pl.scan_delta()``.

    No predicate pushdown — reads the full table as a lazy frame.
    Intended only for use in tests until the full ``PolarsSourceReader``
    (sprint 5) is introduced.

    Args:
        root: Catalog root directory.  Table paths are resolved as
              ``root/<schema>/<table>``.
    """

    def __init__(self, root: Path) -> None:
        self._lake = make(LakeFolder, root=root)

    def read(self, spec: SourceSpec, params_instance: Any) -> pl.LazyFrame:
        """Return a lazy scan of the Delta table referenced by *spec*.

        Uses ``pl.scan_delta()`` to avoid requiring a local ``pyarrow``
        dependency in test environments.
        """
        _ = params_instance
        assert spec.table_ref is not None, f"expected TABLE source, got {spec}"
        path = self._lake.table_path(spec.table_ref)
        return pl.scan_delta(str(path))

    def read_streaming(self, spec: SourceSpec, params_instance: Any) -> pl.LazyFrame:
        """Streaming path: a lazy ``scan_delta`` is already memory-bounded."""
        return self.read(spec, params_instance)


class MinimalPolarsTargetWriter:
    """Minimal :class:`~loom.etl._io.TargetWriter` backed by ``write_delta()``.

    Supports ``REPLACE`` (overwrite) and ``APPEND`` write modes.
    Intended only for use in tests until the full ``PolarsTargetWriter``
    (sprint 5) is introduced.

    Args:
        root: Catalog root directory.
    """

    def __init__(self, root: Path) -> None:
        self._lake = make(LakeFolder, root=root)

    def write(
        self,
        frame: pl.LazyFrame,
        spec: TargetSpec,
        params_instance: Any,
        *,
        streaming: bool = False,
        write_ctx: Any = None,
    ) -> None:
        """Collect *frame* and write it to the Delta table referenced by *spec*."""
        _ = (params_instance, write_ctx)
        assert hasattr(spec, "table_ref") and spec.table_ref is not None, (
            f"expected TABLE target, got {spec}"
        )  # type: ignore[union-attr]
        path = self._lake.table_path(spec.table_ref)  # type: ignore[union-attr]
        path.mkdir(parents=True, exist_ok=True)
        delta_mode = "overwrite" if isinstance(spec, ReplaceSpec) else "append"
        write_deltalake(str(path), frame.collect(), mode=delta_mode)


@pytest.fixture
def polars_reader(delta_root: Path) -> MinimalPolarsSourceReader:
    """Pre-sprint-5 Polars + Delta source reader for integration tests."""
    return MinimalPolarsSourceReader(delta_root)


@pytest.fixture
def polars_writer(delta_root: Path) -> MinimalPolarsTargetWriter:
    """Pre-sprint-5 Polars + Delta target writer for integration tests."""
    return MinimalPolarsTargetWriter(delta_root)


DecodeJson = Callable[..., pl.Series]


@pytest.fixture
def decode_json() -> DecodeJson:
    """Decode a series of JSON texts as one declared column, as a read applies it."""

    def decode(
        frame_type: FrameType, texts: pl.Series, on_mismatch: JsonMismatch = JsonMismatch.FAIL
    ) -> pl.Series:
        column = make(
            JsonColumnSpec, column="payload", frame_type=frame_type, on_mismatch=on_mismatch
        )
        read = make(PolarsDeclaredRead, json_columns=(column,))
        return read.apply(texts.alias("payload").to_frame())["payload"]

    return decode


@dataclass(frozen=True)
class Stores:
    """Store connectors over recording doubles, and each double by its store."""

    stubs: dict[str, StubConnector]
    connectors: StoreConnectors


@pytest.fixture
def stores() -> Stores:
    stubs = {name: StubConnector(name) for name in ("delta", "clickhouse", "mongo", "dynamodb")}
    return Stores(stubs, StoreConnectors(*stubs.values()))


class RecordingAwsClients(AwsClients):
    """AWS clients that record each client asked for; each one serves one stored item."""

    def __init__(self) -> None:
        super().__init__()
        self.requests: list[str] = []

    def client(self, service: str, config: AwsClientConfig) -> Any:
        self.requests.append(service)
        return FakeDynamoDBClient([{"id": {"S": "a"}}])

    def connector(self) -> DynamoDBConnector:
        """A DynamoDB connector that takes its client from here."""
        return DynamoDBConnector(make(AwsClientConfig), self)


@pytest.fixture
def aws_clients() -> RecordingAwsClients:
    return RecordingAwsClients()


class RecordingMongo:
    """A ``pymongo.MongoClient`` that counts the clients it opens."""

    def __init__(self) -> None:
        self.opened = 0

    def __call__(self, **options: Any) -> FakeMongoClient:
        time.sleep(0.05)
        self.opened += 1
        return FakeMongoClient({})

    def connector(self) -> MongoConnector:
        """A MongoDB connector of a configured ``storage.mongo``."""
        return MongoConnector(MongoConnection(url=Dsn("mongodb://host:27017"), database="app"))


@pytest.fixture
def mongo(monkeypatch: pytest.MonkeyPatch) -> RecordingMongo:
    recording = RecordingMongo()
    monkeypatch.setattr("loom.connections.mongo.client.MongoClient", recording)
    return recording


class RecordingClickHouse:
    """A ``clickhouse_connect.get_client`` that counts the clients it opens."""

    def __init__(self, root: Path) -> None:
        self._root = root
        self.opened = 0

    def __call__(self, **options: Any) -> RecordingClickHouse:
        self.opened += 1
        return self

    def insert(self, table: str, data: list[Any], **options: Any) -> None:
        """Accept the rows and keep none."""

    def run_io(self) -> tuple[SourceReader, TargetWriter]:
        """The reader and writer of a Polars run that configures ``storage.clickhouse``."""
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn(str(self._root)))),
            clickhouse=ClickHouseConnection(url=Dsn("clickhouse://host:8123/db")),
        )
        return PolarsETLEngine().for_run(config).io()


@pytest.fixture
def clickhouse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> RecordingClickHouse:
    recording = RecordingClickHouse(tmp_path)
    monkeypatch.setattr("clickhouse_connect.get_client", recording)
    return recording
