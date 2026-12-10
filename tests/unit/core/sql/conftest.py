"""Shared fixtures for the ``loom.core.stores.sql`` unit tests."""

from __future__ import annotations

import sys
from typing import Any

import pytest
from clickhouse_connect.driver import httpclient

from loom.core.observability.observability import Observability
from loom.core.stores.sql.caller_bound import CallerBoundSql
from loom.core.stores.sql.config import SqlConnectionConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.stores.clickhouse import ClickHouseConnectionRegistry, ClickHouseSqlExecutor
from loom.stores.clickhouse._client import enable_repeated_query_params
from tests.helpers.extras import CLICKHOUSE_ISLAND
from tests.helpers.sql import (
    FakeClickHouseClient,
    FakeSqlExecutor,
    RecordingClientFactory,
    make_connection_config,
    make_sql_config,
)
from tests.unit.core.sql.doubles import (
    ROLE_A,
    ROLE_B,
    URLENCODE,
    CallerBoundFactory,
    ClickHouseExecutorFactory,
    ClickHouseRegistryFactory,
    ServiceFactory,
)


@pytest.fixture
def fake_executor() -> FakeSqlExecutor:
    """Fresh call-capturing fake executor per test."""
    return FakeSqlExecutor()


@pytest.fixture
def make_service() -> ServiceFactory:
    """Factory building a ``SqlQueryService`` over a fake 'analytics' connection."""

    def _make(executor: FakeSqlExecutor, connection: SqlConnectionConfig) -> SqlQueryService:
        return SqlQueryService(
            executors={"analytics": executor},
            config=make_sql_config(analytics=connection),
        )

    return _make


@pytest.fixture
def caller_bound(
    fake_executor: FakeSqlExecutor, make_service: ServiceFactory
) -> CallerBoundFactory:
    """Factory building a ``CallerBoundSql`` over ``fake_executor`` as 'analytics'."""

    def build(
        connection: SqlConnectionConfig, *, observability: Observability | None = None
    ) -> CallerBoundSql:
        return CallerBoundSql(
            make_service(fake_executor, connection),
            make_sql_config(analytics=connection),
            observability,
        )

    return build


@pytest.fixture
def clickhouse_executor() -> ClickHouseExecutorFactory:
    """Factory building a ``ClickHouseSqlExecutor`` over a fake client."""

    def build(client: FakeClickHouseClient, **overrides: Any) -> ClickHouseSqlExecutor:
        return ClickHouseSqlExecutor(client=client, config=make_connection_config(**overrides))

    return build


@pytest.fixture
def clickhouse_registry() -> ClickHouseRegistryFactory:
    """Factory building a ``ClickHouseConnectionRegistry`` over a recording client factory."""

    def build(
        factory: RecordingClientFactory, **connections: SqlConnectionConfig
    ) -> ClickHouseConnectionRegistry:
        return ClickHouseConnectionRegistry(
            config=make_sql_config(**connections), client_factory=factory
        )

    return build


@pytest.fixture
def multi_role_registry(
    clickhouse_registry: ClickHouseRegistryFactory,
) -> ClickHouseConnectionRegistry:
    """A registry whose one connection allowlists two roles."""
    return clickhouse_registry(
        RecordingClientFactory(),
        analytics=make_connection_config(allowed_roles=(ROLE_A, ROLE_B), default_role=ROLE_A),
    )


@pytest.fixture
def patched_encoder(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enable the workaround for one test; ``monkeypatch`` restores the driver afterwards."""
    monkeypatch.setattr(httpclient, URLENCODE, getattr(httpclient, URLENCODE))
    enable_repeated_query_params()


@pytest.fixture
def clickhouse_extra_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``clickhouse_connect`` unimportable and evict the loom modules that loaded it."""
    for name in list(sys.modules):
        if name == "clickhouse_connect" or name.startswith("clickhouse_connect."):
            monkeypatch.setitem(sys.modules, name, None)
    monkeypatch.setitem(sys.modules, "clickhouse_connect", None)
    for name in list(sys.modules):
        if name.startswith(("loom.stores.clickhouse", CLICKHOUSE_ISLAND)):
            monkeypatch.delitem(sys.modules, name)
