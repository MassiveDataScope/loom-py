"""Translation of SQLAlchemy ``IntegrityError`` into loom's errors.

:func:`translate_integrity_errors` raises, in place of an ``IntegrityError``,
a :class:`~loom.core.errors.Conflict` for a foreign-key, unique, not-null or
check violation and a :class:`~loom.core.errors.SystemError` for any other,
without chaining the driver exception. The message holds only schema names
(SQLSTATE, constraint, table, column and driver class), never a value from
the row or the statement. Any other error passes through unchanged.

A violation is read from the SQLSTATE and the names psycopg (``diag``) and
asyncpg expose or, for SQLite, from the extended result code ``sqlite3``
names (``sqlite_errorname``).
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

from sqlalchemy.exc import DBAPIError, IntegrityError

from loom.core.errors import CodedError, Conflict, SystemError

_CONFLICT_SENTENCES: Final = {
    "23503": "A referenced entity does not exist",
    "23505": "A record with these values already exists",
    "23502": "A required field is missing",
    "23514": "Value violates check constraint",
}

_SQLITE_SQLSTATES: Final = {
    "SQLITE_CONSTRAINT_FOREIGNKEY": "23503",
    "SQLITE_CONSTRAINT_UNIQUE": "23505",
    "SQLITE_CONSTRAINT_PRIMARYKEY": "23505",
    "SQLITE_CONSTRAINT_ROWID": "23505",
    "SQLITE_CONSTRAINT_NOTNULL": "23502",
    "SQLITE_CONSTRAINT_CHECK": "23514",
}


def sqlstate_of(exc: DBAPIError) -> str | None:
    """The SQLSTATE the driver reports for *exc*: psycopg's ``pgcode`` or asyncpg's ``sqlstate``."""
    original = exc.orig
    return getattr(original, "pgcode", None) or getattr(original, "sqlstate", None)


@dataclass(frozen=True, slots=True)
class IntegrityViolation:
    """What the driver reports about a constraint violation, by name only.

    Each field is empty when the driver does not give it.

    Attributes:
        sqlstate: The SQLSTATE code, or the one a SQLite result code stands for.
        constraint: The violated constraint.
        table: The table.
        column: The column.
        driver: The class name of the driver's own exception.
        result_code: SQLite's extended result code name, such as ``SQLITE_CONSTRAINT_TRIGGER``.
    """

    sqlstate: str
    constraint: str
    table: str
    column: str
    driver: str
    result_code: str

    @classmethod
    def from_integrity_error(cls, exc: IntegrityError) -> IntegrityViolation:
        """Read the names from psycopg's ``diag``, the wrapped asyncpg error or SQLite's code."""
        orig = exc.orig
        wrapped = getattr(orig, "__cause__", None)
        names = getattr(orig, "diag", None) or wrapped
        result_code = getattr(orig, "sqlite_errorname", None) or ""
        sqlstate = sqlstate_of(exc) or _SQLITE_SQLSTATES.get(result_code, "")
        return cls(
            sqlstate=str(sqlstate),
            constraint=getattr(names, "constraint_name", None) or "",
            table=getattr(names, "table_name", None) or "",
            column=getattr(names, "column_name", None) or "",
            driver=type(wrapped or orig).__qualname__,
            result_code=result_code,
        )

    def is_primary_key(self, constraint: str | None) -> bool:
        """Whether the driver identifies a duplicate of this table's primary key."""
        return self.result_code in {"SQLITE_CONSTRAINT_PRIMARYKEY", "SQLITE_CONSTRAINT_ROWID"} or (
            self.sqlstate == "23505" and constraint is not None and self.constraint == constraint
        )

    def error(self) -> CodedError:
        """``Conflict`` naming the constraint or column, if any; ``SystemError`` naming all."""
        sentence = _CONFLICT_SENTENCES.get(self.sqlstate)
        if sentence is not None:
            subject = self.constraint or self.column
            return Conflict(f"{sentence} ({subject})." if subject else f"{sentence}.")
        names = [
            f"{label} {value}"
            for label, value in (
                ("SQLSTATE", self.sqlstate),
                ("table", self.table),
                ("column", self.column),
                ("constraint", self.constraint),
                ("driver", self.driver),
                ("result code", self.result_code),
            )
            if value
        ]
        return SystemError(f"Database integrity violation ({', '.join(names)})")


@asynccontextmanager
async def translate_integrity_errors() -> AsyncGenerator[None]:
    """Raise loom's error in place of an ``IntegrityError`` raised in the block.

    Used as ``async with translate_integrity_errors():`` around the
    statements run in a session, and as ``@translate_integrity_errors()`` on
    an async method that flushes or commits one. The loom error is raised
    without a cause and with its context suppressed; any other error passes
    through unchanged.

    Raises:
        Conflict: For a foreign-key, unique, not-null or check violation,
            naming the constraint, or the column, when the driver gives one.
        SystemError: For any other integrity violation, naming the SQLSTATE,
            table, column, constraint, driver class and SQLite result code
            the driver gives.
    """
    try:
        yield
    except IntegrityError as exc:
        raise IntegrityViolation.from_integrity_error(exc).error() from None
