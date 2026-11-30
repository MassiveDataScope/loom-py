"""Translation of SQLAlchemy ``IntegrityError`` into loom's errors.

:func:`translate_integrity_errors` raises, in place of an ``IntegrityError``,
a :class:`~loom.core.errors.Conflict` for a foreign-key, unique, not-null or
check violation and a :class:`~loom.core.errors.SystemError` for any other,
without chaining the driver exception. The message holds only schema names
(SQLSTATE, constraint, table, column and driver class), never a value from
the row or the statement. Any other error passes through unchanged.

A violation is read from the SQLSTATE and the names psycopg (``diag``) and
asyncpg expose or, for a driver with no SQLSTATE such as SQLite, from its
constraint message.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Final

from sqlalchemy.exc import IntegrityError

from loom.core.errors import CodedError, Conflict, SystemError

_CONFLICT_MESSAGES: Final = {
    "23503": "A referenced entity does not exist{constraint}.",
    "23505": "A record with these values already exists{constraint}.",
    "23502": "Field '{column}' is required.",
    "23514": "Value violates check constraint{constraint}.",
}

_SQLITE_SQLSTATES: Final = (
    (re.compile(r"FOREIGN KEY constraint failed", re.IGNORECASE), "23503"),
    (re.compile(r"UNIQUE constraint failed: (?P<constraint>.+)", re.IGNORECASE), "23505"),
    (re.compile(r"NOT NULL constraint failed: (?P<column>.+)", re.IGNORECASE), "23502"),
    (re.compile(r"CHECK constraint failed: (?P<constraint>.+)", re.IGNORECASE), "23514"),
)


@dataclass(frozen=True, slots=True)
class _Violation:
    """What the driver reports about a constraint violation, by name only.

    Each field is empty when the driver does not give it.

    Attributes:
        sqlstate: The SQLSTATE code.
        constraint: The violated constraint.
        table: The table.
        column: The column.
        driver: The class name of the driver's own exception.
    """

    sqlstate: str
    constraint: str
    table: str
    column: str
    driver: str

    @classmethod
    def of(cls, exc: IntegrityError) -> _Violation:
        """Read the names from psycopg's ``diag``, the wrapped asyncpg error or SQLite's message."""
        orig = exc.orig
        wrapped = getattr(orig, "__cause__", None)
        names = getattr(orig, "diag", None) or wrapped
        code = getattr(orig, "pgcode", None) or getattr(orig, "sqlstate", None)
        violation = cls(
            sqlstate=str(code or ""),
            constraint=getattr(names, "constraint_name", None) or "",
            table=getattr(names, "table_name", None) or "",
            column=getattr(names, "column_name", None) or "",
            driver=type(wrapped or orig).__qualname__,
        )
        return violation if code else violation._with_message_names(str(orig))

    def _with_message_names(self, message: str) -> _Violation:
        """This violation with the SQLSTATE and names a SQLite constraint message stands for."""
        for pattern, sqlstate in _SQLITE_SQLSTATES:
            match = pattern.search(message)
            if match:
                return replace(self, sqlstate=sqlstate, **match.groupdict())
        return self

    def error(self) -> CodedError:
        """``Conflict`` for a SQLSTATE with a message, :meth:`unclassified` otherwise."""
        template = _CONFLICT_MESSAGES.get(self.sqlstate)
        if template is None:
            return self.unclassified()
        return Conflict(
            template.format(
                constraint=f" ({self.constraint})" if self.constraint else "",
                column=self.column or "unknown",
            )
        )

    def unclassified(self) -> SystemError:
        """The error for a violation no rule recognises, with every name the driver gave."""
        names = [
            f"{label} {value}"
            for label, value in (
                ("SQLSTATE", self.sqlstate),
                ("table", self.table),
                ("column", self.column),
                ("constraint", self.constraint),
                ("driver", self.driver),
            )
            if value
        ]
        return SystemError(f"Database integrity violation ({', '.join(names)})")


def classify_integrity_error(exc: IntegrityError) -> CodedError:
    """The loom error for *exc*, named by schema names only.

    Returns:
        A :class:`~loom.core.errors.Conflict` for a foreign-key, unique,
        not-null or check violation; a :class:`~loom.core.errors.SystemError`
        for any other.
    """
    return _Violation.of(exc).error()


@asynccontextmanager
async def translate_integrity_errors() -> AsyncIterator[None]:
    """Raise loom's error in place of an ``IntegrityError`` raised in the block.

    Used as ``async with translate_integrity_errors():`` around the
    statements run in a session, and as ``@translate_integrity_errors()`` on
    an async method that flushes or commits one. The loom error is
    :func:`classify_integrity_error`'s, raised without a cause and with its
    context suppressed; any other error passes through unchanged.

    Raises:
        Conflict: For a foreign-key, unique, not-null or check violation.
        SystemError: For any other integrity violation.
    """
    try:
        yield
    except IntegrityError as exc:
        raise classify_integrity_error(exc) from None
