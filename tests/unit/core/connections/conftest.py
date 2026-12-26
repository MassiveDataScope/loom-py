"""Fixtures for the connections tests: AWS clients, storage sections and sink connections."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.connections.aws import AwsClients, RdsAuthToken
from loom.connections.aws._reader_client import ReaderClient
from loom.core.config import ConfigContext
from loom.core.connections import AwsClientConfig, ClickHouseConnection
from loom.core.stores.catalog import StoreKey
from loom.etl.storage._config import (
    StorageConfig,
    convert_storage_config,
    normalise_storage_section,
)
from loom.testing import make
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.persistence import catalog_of
from tests.helpers.rds import FakeRdsSigner, FakeWallClock

SinkConnectionAt = Callable[[dict[str, Any]], ClickHouseConnection]
StorageAt = Callable[[dict[str, Any]], StorageConfig]


class _PooledClient:
    """Holds a pooled connection from its first call until it is closed."""

    def __init__(self) -> None:
        self.connected = False
        self.closes = 0

    def call(self) -> None:
        self.connected = True

    def close(self) -> None:
        self.connected = False
        self.closes += 1


@pytest.fixture
def clients() -> AwsClients:
    return AwsClients()


@pytest.fixture
def pooled(monkeypatch: pytest.MonkeyPatch) -> FakeAwsIsland:
    return FakeAwsIsland(client=_PooledClient()).install(monkeypatch)


@pytest.fixture
def reader_client(clients: AwsClients) -> ReaderClient:
    return make(
        ReaderClient,
        clients=clients,
        service="ssm",
        region="eu-west-3",
        reader="SsmParameterReader",
    )


@pytest.fixture
def storage() -> StorageAt:
    return lambda sections: convert_storage_config(
        normalise_storage_section(sections), environment=None
    )


@pytest.fixture
def sink_connection() -> SinkConnectionAt:
    def resolve(store: dict[str, Any]) -> ClickHouseConnection:
        from loom.streaming.nodes._table.config import ClickHouseSinkStore

        ctx = ConfigContext.from_dict({"stores": {"warehouse": {"backend": "clickhouse", **store}}})
        return ClickHouseSinkStore(catalog_of(ctx).specs[StoreKey("warehouse")]).connection()

    return resolve


@pytest.fixture
def rds_token(rds_signer: FakeRdsSigner, wall_clock: FakeWallClock) -> RdsAuthToken:
    return RdsAuthToken(
        make(AwsClientConfig), host="db.invalid", port=6543, username="app", clock=wall_clock
    )
