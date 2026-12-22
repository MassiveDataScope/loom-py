"""The store section's keys reach Postgres.

``read_timeout`` becomes asyncpg's ``command_timeout`` through
``DatabaseConfig.client_options()``: a ``pg_sleep`` longer than the bound fails
close to it instead of running to its end. ``isolation_level`` is the level of
every session's transaction.
"""

from __future__ import annotations

import time

import pytest
from sqlalchemy import text

from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig, IsolationLevel
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make

pytestmark = pytest.mark.integration

_READ_TIMEOUT = 1
_SLEEP_SECONDS = 4


class TestDriverTimeouts:
    async def test_a_statement_longer_than_read_timeout_fails_at_the_bound(
        self, pg_admin_uri: str
    ) -> None:
        config = DatabaseConfig(
            url=Dsn(pg_admin_uri), connect_timeout=5, read_timeout=_READ_TIMEOUT
        )
        manager = SessionManager.build(config, SERVER_PROFILE, database=DEFAULT_STORE)
        started = time.perf_counter()
        statement = text("SELECT pg_sleep(:s)")
        try:
            async with manager.engine.connect() as connection:
                with pytest.raises(Exception) as raised:
                    await connection.execute(statement, {"s": _SLEEP_SECONDS})
        finally:
            await manager.close()
        elapsed = time.perf_counter() - started

        assert "timeout" in f"{type(raised.value).__name__} {raised.value}".lower()
        assert elapsed < _SLEEP_SECONDS - 1


class TestIsolationLevel:
    async def test_a_session_runs_at_the_section_s_level(self, pg_admin_uri: str) -> None:
        config = make(
            DatabaseConfig, url=Dsn(pg_admin_uri), isolation_level=IsolationLevel.SERIALIZABLE
        )
        manager = SessionManager.build(config, SERVER_PROFILE, database=DEFAULT_STORE)
        try:
            async with manager.session() as session:
                level = (await session.execute(text("SHOW transaction_isolation"))).scalar()
        finally:
            await manager.close()

        assert level == "serializable"
