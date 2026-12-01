from __future__ import annotations

import pytest

from loom.stores.sqlalchemy.migrations.session import LOCK, UNLOCK, MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import LOCK_TIMEOUT, SCHEMA_LOCK


class TestSchemaLock:
    def test_the_lock_timeout_is_set_before_waiting_for_the_schema_lock(self, connection) -> None:
        with MigrationSession(connection, "app").schema_lock():
            assert connection.statements == [LOCK_TIMEOUT, LOCK]

    @pytest.mark.parametrize(
        ("invalidated", "released"),
        [(False, [UNLOCK]), (True, [])],
        ids=["live-backend-unlocks", "invalidated-backend-never-reconnects"],
    )
    def test_the_unlock_runs_only_on_the_backend_holding_the_lock(
        self, connection, invalidated: bool, released: list[str]
    ) -> None:
        with MigrationSession(connection, "app").schema_lock():
            connection.invalidated = invalidated

        assert connection.statements == [LOCK_TIMEOUT, LOCK, *released]

    @pytest.mark.parametrize(
        ("statement", "function"),
        [(LOCK, "pg_advisory_lock"), (UNLOCK, "pg_advisory_unlock")],
        ids=["lock", "unlock"],
    )
    def test_the_session_lock_shares_the_schema_lock_key(
        self, statement: str, function: str
    ) -> None:
        key = SCHEMA_LOCK.removeprefix("SELECT pg_advisory_xact_lock")

        assert statement == f"SELECT {function}{key}"
