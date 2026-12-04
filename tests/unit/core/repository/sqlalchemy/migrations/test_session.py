from __future__ import annotations

import sqlite3
from contextlib import suppress

import pytest
from sqlalchemy import Connection, create_engine, event, text

from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    DEFAULT_STATEMENT_TIMEOUT,
    LOCK_TIMEOUT,
    SESSION_LOCK,
    SESSION_UNLOCK,
    validate_timeout,
)
from tests.unit.core.repository.sqlalchemy.migrations.conftest import (
    COMMIT,
    ROLLBACK,
    StatementRecorder,
)


@pytest.fixture
def settings() -> list[str]:
    return []


@pytest.fixture
def sqlite_connection(settings: list[str]) -> Connection:
    """A SQLite connection whose ``set_config`` records the setting each call names."""
    engine = create_engine("sqlite://")

    @event.listens_for(engine, "connect")
    def register(dbapi: sqlite3.Connection, _record: object) -> None:
        dbapi.create_function("set_config", 3, lambda name, *_: settings.append(name))

    return engine.connect()


class TestSchemaLock:
    @pytest.mark.parametrize(
        ("invalidated", "raises", "released"),
        [
            (False, False, [ROLLBACK, SESSION_UNLOCK, COMMIT]),
            (False, True, [ROLLBACK, SESSION_UNLOCK, COMMIT]),
            (True, False, []),
            (True, True, []),
        ],
        ids=["live-clean", "live-raises", "invalidated-clean", "invalidated-raises"],
    )
    def test_the_release_touches_only_a_live_connection(
        self,
        session: MigrationSession,
        connection: StatementRecorder,
        invalidated: bool,
        raises: bool,
        released: list[str],
    ) -> None:
        with suppress(RuntimeError), session.schema_lock():
            connection.invalidated = invalidated
            if raises:
                raise RuntimeError

        assert connection.statements == [LOCK_TIMEOUT, SESSION_LOCK, *released]


class TestOwnTransaction:
    @pytest.mark.parametrize(
        ("invalidated", "committed"),
        [(False, [COMMIT]), (True, [])],
        ids=["live-commits-before-only", "invalidated-never-commits"],
    )
    def test_a_raising_block_is_never_committed(
        self,
        session: MigrationSession,
        connection: StatementRecorder,
        invalidated: bool,
        committed: list[str],
    ) -> None:
        connection.invalidated = invalidated

        with pytest.raises(RuntimeError), session.own_transaction():
            raise RuntimeError

        assert connection.statements == committed


class TestTimeouts:
    @pytest.mark.parametrize("value", ["5s", "250ms", "2min", "0"])
    def test_timeouts_accept_postgres_durations(self, value: str) -> None:
        assert validate_timeout(value) == value

    @pytest.mark.parametrize("value", ["5s; DROP TABLE x", "", "five", "5 s", "1h"])
    def test_timeouts_reject_anything_else(self, value: str) -> None:
        with pytest.raises(ValueError, match="timeout"):
            validate_timeout(value)

    def test_transactions_begun_after_the_block_get_no_timeouts(
        self, sqlite_connection: Connection, settings: list[str]
    ) -> None:
        session = MigrationSession(
            sqlite_connection, "app", DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT
        )

        with session.timeouts():
            sqlite_connection.execute(text("SELECT 1"))
            sqlite_connection.commit()
        sqlite_connection.execute(text("SELECT 1"))

        assert settings == ["lock_timeout", "statement_timeout"]
