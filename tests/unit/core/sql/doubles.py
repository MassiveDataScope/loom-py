"""Doubles shared by the ``loom.core.stores.sql`` unit tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from loom.core.observability.observability import Observability
from loom.core.stores.sql.caller_bound import CallerBoundSql
from loom.core.stores.sql.config import SqlConnectionConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.stores.clickhouse import ClickHouseConnectionRegistry, ClickHouseSqlExecutor
from tests.helpers.sql import FakeClickHouseClient, FakeSqlExecutor, RecordingClientFactory

URLENCODE = "urlencode"
ROLE_A = "role_a"
ROLE_B = "role_b"

ServiceFactory = Callable[[FakeSqlExecutor, SqlConnectionConfig], SqlQueryService]
"""Build a ``SqlQueryService`` over one fake ``analytics`` connection."""


class CallerBoundFactory(Protocol):
    """Build a ``CallerBoundSql`` over the test's fake ``analytics`` executor."""

    def __call__(
        self, connection: SqlConnectionConfig, *, observability: Observability | None = None
    ) -> CallerBoundSql: ...


class ClickHouseExecutorFactory(Protocol):
    """Build a ``ClickHouseSqlExecutor`` over *client*, on a connection with *overrides*."""

    def __call__(self, client: FakeClickHouseClient, **overrides: Any) -> ClickHouseSqlExecutor: ...


class ClickHouseRegistryFactory(Protocol):
    """Build a registry of *connections* whose clients come from *factory*."""

    def __call__(
        self, factory: RecordingClientFactory, **connections: SqlConnectionConfig
    ) -> ClickHouseConnectionRegistry: ...


class FailingCloseClient(FakeClickHouseClient):
    """Client whose ``close`` always fails — exercises the isolated shutdown path."""

    async def close(self) -> None:
        raise RuntimeError("close failed")
