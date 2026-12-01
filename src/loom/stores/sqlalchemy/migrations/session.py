"""The connection one Alembic run migrates through: its schema lock, timeouts and commits."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final

from sqlalchemy import Connection, event, text

from loom.stores.sqlalchemy.scoped_ddl import (
    LOCK_TIMEOUT,
    SESSION_LOCK,
    SESSION_UNLOCK,
    validate_timeout,
)

_SET_TIMEOUTS: Final = (
    "SELECT set_config('lock_timeout', :lock, true), "
    "set_config('statement_timeout', :statement, true)"
)


@dataclass(frozen=True, slots=True)
class MigrationSession:
    """One synchronous connection migrating ``schema``, the owner of its lock, timeouts and commits.

    The schema lock is the session advisory lock the bootstrap and
    ``create_schema`` take as a transaction lock, so none of them runs next to
    a migration. Once SQLAlchemy invalidates the connection the session touches
    it no more: the backend died with its lock, and any statement would
    reconnect to a new one.

    Raises:
        InvalidValue: When a timeout is not a Postgres duration.
    """

    connection: Connection
    schema: str
    lock_timeout: str
    statement_timeout: str

    def __post_init__(self) -> None:
        validate_timeout(self.lock_timeout)
        validate_timeout(self.statement_timeout)

    @contextmanager
    def schema_lock(self) -> Iterator[None]:
        """Hold the schema's lock, waiting at most ``lock_timeout`` for it, and release it on exit.

        The release rolls back first, so work the block did not commit is discarded.
        """
        self.connection.execute(text(LOCK_TIMEOUT), {"lock": self.lock_timeout})
        self.connection.execute(text(SESSION_LOCK), {"schema": self.schema})
        try:
            yield
        finally:
            if self._is_live:
                self.connection.rollback()
                self.connection.execute(text(SESSION_UNLOCK), {"schema": self.schema})
                self.commit()

    @contextmanager
    def timeouts(self) -> Iterator[None]:
        """Set the timeouts on every transaction the block begins, and on none after it.

        The transaction already open when the block starts keeps its settings.
        """
        timeouts = {"lock": self.lock_timeout, "statement": self.statement_timeout}

        def on_begin(conn: Connection) -> None:
            conn.execute(text(_SET_TIMEOUTS), timeouts)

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
        if self._is_live:
            self.connection.commit()

    @contextmanager
    def own_transaction(self) -> Iterator[None]:
        """Run the block in its own transaction, committed only when the block raises nothing."""
        self.commit()
        yield
        self.commit()

    @property
    def _is_live(self) -> bool:
        return not self.connection.invalidated
