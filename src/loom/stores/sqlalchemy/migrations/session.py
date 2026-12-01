"""The connection one Alembic run migrates through: its schema lock, timeouts and commits."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final

from sqlalchemy import Connection, event, text

from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    DEFAULT_STATEMENT_TIMEOUT,
    LOCK_TIMEOUT,
    SESSION_LOCK,
    SESSION_UNLOCK,
    validate_timeout,
)

_SET_TIMEOUTS_SQL: Final = (
    "SELECT set_config('lock_timeout', :lock, true), "
    "set_config('statement_timeout', :statement, true)"
)
_SET_TIMEOUTS: Final = text(_SET_TIMEOUTS_SQL)
_LOCK: Final = text(SESSION_LOCK)
_UNLOCK: Final = text(SESSION_UNLOCK)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)


@dataclass(frozen=True, slots=True)
class MigrationSession:
    """One synchronous connection migrating ``schema``, the owner of its lock, timeouts and commits.

    The schema lock is the session advisory lock the bootstrap and
    ``create_schema`` take as a transaction lock, so none of them runs next to
    a migration.

    Raises:
        InvalidValue: When a timeout is not a Postgres duration.
    """

    connection: Connection
    schema: str
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT
    statement_timeout: str = DEFAULT_STATEMENT_TIMEOUT

    def __post_init__(self) -> None:
        validate_timeout(self.lock_timeout)
        validate_timeout(self.statement_timeout)

    @contextmanager
    def schema_lock(self) -> Iterator[None]:
        """Hold the schema's lock, waiting at most ``lock_timeout`` for it, and release it on exit.

        The release rolls back first, so work the block did not commit is
        discarded. A connection SQLAlchemy invalidated is left alone: the lock
        died with its backend, and an unlock would reconnect to a new one.
        """
        self.connection.execute(_LOCK_TIMEOUT, {"lock": self.lock_timeout})
        self.connection.execute(_LOCK, {"schema": self.schema})
        try:
            yield
        finally:
            if not self.connection.invalidated:
                self.connection.rollback()
                self.connection.execute(_UNLOCK, {"schema": self.schema})
                self.connection.commit()

    @contextmanager
    def timeouts(self) -> Iterator[None]:
        """Set the timeouts on every transaction the block begins, and on none after it.

        The transaction already open when the block starts keeps its settings.
        """
        timeouts = {"lock": self.lock_timeout, "statement": self.statement_timeout}

        def on_begin(conn: Connection) -> None:
            conn.execute(_SET_TIMEOUTS, timeouts)

        event.listen(self.connection, "begin", on_begin)
        try:
            yield
        finally:
            event.remove(self.connection, "begin", on_begin)

    def commit(self) -> None:
        """Commit; Alembic's ``context.configure`` must come next, with no statement before it.

        Alembic records at configure time whether a transaction is open, and
        a run that finds one does not commit each revision on its own.
        """
        self.connection.commit()

    @contextmanager
    def own_transaction(self) -> Iterator[None]:
        """Run the block in its own transaction, committed only when the block raises nothing."""
        self.connection.commit()
        yield
        self.connection.commit()
