"""The connection one Alembic run migrates through: its schema lock, timeouts and commits."""

from __future__ import annotations

import re
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Final

from sqlalchemy import Connection, event, text

from loom.core.config import ConfigError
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
_REFUSE_FILTERED_ROWS: Final = "SELECT set_config('row_security', 'off', true)"
_HAS_WRITTEN: Final = "SELECT pg_current_xact_id_if_assigned() IS NOT NULL"
_REVIEWED: Final = "loom.reviewed"
_CONCURRENT_INDEX: Final = re.compile(
    r"\s*((CREATE\s+(UNIQUE\s+)?INDEX|DROP\s+INDEX|REINDEX\s*(\([^)]*\))?\s*[A-Z]+)"
    r"\s+CONCURRENTLY|REINDEX\s*\([^)]*\bCONCURRENTLY)\b",
    re.IGNORECASE,
)
_TRANSACTION_END: Final = re.compile(r"\s*(COMMIT|END|ABORT|ROLLBACK(?!\s+TO\b))\b", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class MigrationSession:
    """One synchronous connection migrating ``schema``, the owner of its lock, timeouts and commits.

    The schema lock is the session advisory lock the bootstrap and
    ``StoreSchema.create_tables`` take as a transaction lock, so none of them runs next to
    a migration. Once SQLAlchemy invalidates the connection the session touches
    it no more: the backend died with its lock, and any statement would
    reconnect to a new one. With ``refuses_filtered_rows`` a statement that
    row-level security would filter is an error instead.

    Raises:
        InvalidValue: When a timeout is not a Postgres duration.
    """

    connection: Connection
    schema: str
    lock_timeout: str
    statement_timeout: str
    refuses_filtered_rows: bool = False

    def __post_init__(self) -> None:
        validate_timeout(self.lock_timeout)
        validate_timeout(self.statement_timeout)

    @contextmanager
    def schema_lock(self) -> Generator[None]:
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
    def timeouts(self) -> Generator[None]:
        """Set the timeouts on every transaction the block begins, and on none after it.

        The transaction already open when the block starts keeps its settings,
        and an ``AUTOCOMMIT`` block takes none.
        """
        timeouts = {"lock": self.lock_timeout, "statement": self.statement_timeout}

        def on_begin(conn: Connection) -> None:
            if self._is_autocommit(conn):
                return
            conn.execute(text(_SET_TIMEOUTS), timeouts)
            if self.refuses_filtered_rows:
                conn.execute(text(_REFUSE_FILTERED_ROWS))

        event.listen(self.connection, "begin", on_begin)
        try:
            yield
        finally:
            event.remove(self.connection, "begin", on_begin)

    @contextmanager
    def reviewed_commits(self) -> Generator[None]:
        """Let the block commit no unreviewed change.

        A transaction that wrote commits only after :meth:`mark_reviewed`, no
        statement ends a transaction, and in ``AUTOCOMMIT`` only the
        ``CONCURRENTLY`` index statements run.

        Raises:
            ConfigError: Before the statement runs or the transaction commits.
        """
        listeners = (
            ("before_cursor_execute", self._require_reviewable),
            ("commit", self._require_reviewed),
        )
        for name, listener in listeners:
            event.listen(self.connection, name, listener)
        try:
            yield
        finally:
            for name, listener in listeners:
                event.remove(self.connection, name, listener)
            if self._is_live:
                self.connection.info.pop(_REVIEWED, None)

    def mark_reviewed(self) -> None:
        """Let the open transaction commit."""
        self.connection.info[_REVIEWED] = True

    def commit(self) -> None:
        """Commit the work done since the last commit."""
        if self._is_live:
            self.connection.commit()

    @contextmanager
    def own_transaction(self) -> Generator[None]:
        """Run the block in its own transaction, committed only when the block raises nothing."""
        self.commit()
        yield
        self.commit()

    @staticmethod
    def _is_autocommit(conn: Connection) -> bool:
        return conn.get_execution_options().get("isolation_level") == "AUTOCOMMIT"

    @staticmethod
    def _require_reviewable(conn: Connection, _cursor: Any, statement: str, *_args: Any) -> None:
        """Refuse a statement the review would miss, naming its verb: its text may hold values."""
        verb = "".join(statement.split(maxsplit=1)[:1]).upper()
        if _TRANSACTION_END.match(statement):
            raise ConfigError(
                f"{verb} ends the transaction before its review: remove it; "
                "CONCURRENTLY index statements run inside autocommit_block()"
            )
        if not MigrationSession._is_autocommit(conn) or _CONCURRENT_INDEX.match(statement):
            return
        raise ConfigError(
            "only CREATE INDEX, DROP INDEX and REINDEX ... CONCURRENTLY run inside "
            f"autocommit_block(): move {verb} out of the block"
        )

    @staticmethod
    def _require_reviewed(conn: Connection) -> None:
        """Refuse the commit of unreviewed changes, rolling them back at the driver first.

        SQLAlchemy drops the transaction of a failed commit without rolling it
        back, so the next commit on the connection would take the changes.
        """
        if MigrationSession._is_autocommit(conn) or conn.info.pop(_REVIEWED, False):
            return
        if not conn.execute(text(_HAS_WRITTEN)).scalar():
            return
        conn.connection.rollback()
        raise ConfigError(
            "this commit holds changes no review has seen: loom commits a revision after its "
            "review, so remove any commit of its own; before autocommit_block() a revision "
            "changes nothing, so move those changes to a revision of their own"
        )

    @property
    def _is_live(self) -> bool:
        return not self.connection.invalidated
