from __future__ import annotations

import pytest

from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import (
    LOCK_TIMEOUT,
    SCHEMA_LOCK,
    SESSION_LOCK,
    SESSION_UNLOCK,
)


class TestSchemaLock:
    @pytest.mark.parametrize(
        ("invalidated", "released"),
        [(False, [SESSION_UNLOCK]), (True, [])],
        ids=["live-backend-unlocks", "invalidated-backend-never-reconnects"],
    )
    def test_the_unlock_runs_only_on_the_backend_holding_the_lock(
        self, connection, invalidated: bool, released: list[str]
    ) -> None:
        with MigrationSession(connection, "app").schema_lock():
            connection.invalidated = invalidated

        assert connection.statements == [LOCK_TIMEOUT, SESSION_LOCK, *released]

    @pytest.mark.parametrize(
        ("statement", "function"),
        [(SESSION_LOCK, "pg_advisory_lock"), (SESSION_UNLOCK, "pg_advisory_unlock")],
        ids=["lock", "unlock"],
    )
    def test_the_session_lock_shares_the_schema_lock_key(
        self, statement: str, function: str
    ) -> None:
        key = SCHEMA_LOCK.removeprefix("SELECT pg_advisory_xact_lock")

        assert statement == f"SELECT {function}{key}"
