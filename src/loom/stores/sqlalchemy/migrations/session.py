"""The connection one Alembic run migrates through: its schema lock, timeouts and commits."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final

from sqlalchemy import Connection, event, text

from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    DEFAULT_STATEMENT_TIMEOUT,
    LOCK_TIMEOUT,
    validate_timeout,
)

LOCK: Final = "SELECT pg_advisory_lock(hashtextextended('loom.schema:' || :schema, 0))"
UNLOCK: Final = "SELECT pg_advisory_unlock(hashtextextended('loom.schema:' || :schema, 0))"
SET_TIMEOUTS: Final = (
    "SELECT set_config('lock_timeout', :lock, true), "
    "set_config('statement_timeout', :statement, true)"
)
_LOCK: Final = text(LOCK)
_UNLOCK: Final = text(UNLOCK)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_SET_TIMEOUTS: Final = text(SET_TIMEOUTS)


@dataclass(frozen=True, slots=True)
class MigrationSession:
    """One synchronous connection migrating ``schema``, the owner of its lock, timeouts and commits.

    The schema lock is the session advisory lock the bootstrap and
    ``create_schema`` take as a transaction lock, so none of them runs next to
    a migration.
    """

    connection: Connection
    schema: str
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT
    statement_timeout: str = DEFAULT_STATEMENT_TIMEOUT

    @contextmanager
    def schema_lock(self) -> Iterator[None]:
        """Hold the schema's lock, waiting at most ``lock_timeout`` for it, and release it on exit.

        The release rolls back first, so work the block did not commit is
        discarded. A connection SQLAlchemy invalidated is left alone: the lock
        died with its backend, and an unlock would reconnect to a new one.
        """
        self.connection.execute(_LOCK_TIMEOUT, {"lock": validate_timeout(self.lock_timeout)})
        self.connection.execute(_LOCK, {"schema": self.schema})
        try:
            yield
        finally:
            if not self.connection.invalidated:
                self.connection.rollback()
                self.connection.execute(_UNLOCK, {"schema": self.schema})
                self.connection.commit()

    def commit_and_run(self, run_migrations: Callable[[], None]) -> None:
        """Commit, then run ``run_migrations`` with the timeouts set on every transaction it begins.

        No statement runs between the commit and ``run_migrations``, so
        Alembic finds no open transaction when it configures its context.
        """
        self.connection.commit()
        timeouts = {
            "lock": validate_timeout(self.lock_timeout),
            "statement": validate_timeout(self.statement_timeout),
        }

        def on_begin(conn: Connection) -> None:
            conn.execute(_SET_TIMEOUTS, timeouts)

        event.listen(self.connection, "begin", on_begin)
        run_migrations()

    def commit(self) -> None:
        """Commit the work done since the last commit."""
        self.connection.commit()
