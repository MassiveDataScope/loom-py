from __future__ import annotations

import sqlite3

import pytest
from sqlalchemy import Connection, create_engine, event, text

from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    DEFAULT_STATEMENT_TIMEOUT,
    LOCK_TIMEOUT,
    SESSION_LOCK,
    SESSION_UNLOCK,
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
    def test_a_live_connection_rolls_back_unlocks_and_commits_on_release(
        self, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        with session.schema_lock():
            pass

        assert connection.statements == [
            LOCK_TIMEOUT,
            SESSION_LOCK,
            ROLLBACK,
            SESSION_UNLOCK,
            COMMIT,
        ]

    def test_an_invalidated_connection_is_left_untouched_on_release(
        self, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        with session.schema_lock():
            connection.invalidated = True

        assert connection.statements == [LOCK_TIMEOUT, SESSION_LOCK]


class TestCommits:
    def test_an_invalidated_connection_is_never_committed(
        self, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        connection.invalidated = True

        session.commit()

        assert connection.statements == []

    def test_an_own_transaction_that_raises_is_not_committed(
        self, session: MigrationSession, connection: StatementRecorder
    ) -> None:
        with pytest.raises(RuntimeError), session.own_transaction():
            raise RuntimeError

        assert connection.statements == [COMMIT]


class TestTimeouts:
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
