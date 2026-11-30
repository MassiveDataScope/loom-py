"""SQLAlchemy IntegrityError classification and handling decorator.

Converts low-level database constraint violations into domain
:class:`~loom.core.errors.CodedError` subclasses so the application layer
never sees driver-specific exception types. Any other driver error is raised
as the driver raised it.

The error loom raises names the violation by schema names only (SQLSTATE,
constraint, table, column and driver class), never by the values the driver
quotes, and does not chain the driver exception: its text repeats the
statement, the bound parameters and PostgreSQL's ``DETAIL`` with the failing
row.

Constraint violations are recognised in priority order:

1. **SQLSTATE code** — used by PostgreSQL via psycopg2 (``exc.orig.pgcode``),
   psycopg3, and asyncpg (``exc.orig.sqlstate``). Names are read from
   psycopg's ``diag`` object or from the asyncpg exception SQLAlchemy's
   adapter wraps.
2. **Message pattern matching** — used for SQLite and any other driver that
   does not expose a SQLSTATE. SQLite's constraint messages name columns and
   constraints, never values.

Usage::

    from loom.stores.sqlalchemy.integrity import handle_integrity_errors

    class MyMixin:
        @handle_integrity_errors
        async def create(self, data: Struct) -> Output:
            ...
"""

from __future__ import annotations

import re
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from functools import wraps
from typing import Any, ParamSpec, TypeVar

from sqlalchemy.exc import IntegrityError

from loom.core.errors import CodedError, Conflict, SystemError

P = ParamSpec("P")
R = TypeVar("R")


@dataclass(frozen=True, slots=True)
class _Violation:
    """What the driver reports about a constraint violation, by name only.

    Attributes:
        sqlstate: The SQLSTATE code, ``None`` for a driver that has none.
        constraint: The violated constraint, empty when the driver names none.
        table: The table, likewise.
        column: The column, likewise.
        driver: The class name of the driver's own exception.
    """

    sqlstate: str | None
    constraint: str
    table: str
    column: str
    driver: str

    @classmethod
    def of(cls, exc: IntegrityError) -> _Violation:
        """Read the names from psycopg's ``diag`` or from the wrapped asyncpg exception."""
        orig = exc.orig
        wrapped = getattr(orig, "__cause__", None)
        names = getattr(orig, "diag", None) or wrapped
        code = getattr(orig, "pgcode", None) or getattr(orig, "sqlstate", None)
        return cls(
            sqlstate=str(code) if code else None,
            constraint=cls._read(names, "constraint_name"),
            table=cls._read(names, "table_name"),
            column=cls._read(names, "column_name"),
            driver=type(wrapped or orig).__qualname__,
        )

    @staticmethod
    def _read(source: object, attr: str) -> str:
        return str(getattr(source, attr, "") or "")

    @property
    def named_constraint(self) -> str:
        """`` (constraint)`` to append to a message, or empty when unnamed."""
        return f" ({self.constraint})" if self.constraint else ""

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


_PG_CONFLICTS: dict[str, Callable[[_Violation], Conflict]] = {
    "23503": lambda v: Conflict(f"A referenced entity does not exist{v.named_constraint}."),
    "23505": lambda v: Conflict(f"A record with these values already exists{v.named_constraint}."),
    "23502": lambda v: Conflict(f"Field '{v.column or 'unknown'}' is required."),
    "23514": lambda v: Conflict(f"Value violates check constraint{v.named_constraint}."),
}


_SqliteFactory = Callable[[re.Match[str]], CodedError]

_SQLITE_PATTERNS: list[tuple[re.Pattern[str], _SqliteFactory]] = [
    (
        re.compile(r"FOREIGN KEY constraint failed", re.IGNORECASE),
        lambda _: Conflict("A referenced entity does not exist."),
    ),
    (
        re.compile(r"UNIQUE constraint failed: (?P<cols>.+)", re.IGNORECASE),
        lambda m: Conflict(f"A record with these values already exists ({m.group('cols')})."),
    ),
    (
        re.compile(r"NOT NULL constraint failed: (?P<col>.+)", re.IGNORECASE),
        lambda m: Conflict(f"Field '{m.group('col')}' is required."),
    ),
    (
        re.compile(r"CHECK constraint failed: (?P<name>.+)", re.IGNORECASE),
        lambda m: Conflict(f"Value violates check constraint ({m.group('name')})."),
    ),
]


def classify_integrity_error(exc: IntegrityError) -> CodedError:
    """Convert a SQLAlchemy ``IntegrityError`` to a domain :class:`~loom.core.errors.CodedError`.

    Tries SQLSTATE-based classification first (PostgreSQL / asyncpg), then
    falls back to message-pattern matching (SQLite and other drivers). The
    message names the constraint, table, column, SQLSTATE or driver class,
    never a value from the row or the statement.

    Args:
        exc: The ``IntegrityError`` raised by SQLAlchemy.

    Returns:
        A :class:`~loom.core.errors.Conflict` for constraint violations or a
        :class:`~loom.core.errors.SystemError` for unrecognised violations.
    """
    violation = _Violation.of(exc)
    if violation.sqlstate is not None:
        conflict = _PG_CONFLICTS.get(violation.sqlstate)
        return violation.unclassified() if conflict is None else conflict(violation)
    message = str(exc.orig)
    for pattern, factory in _SQLITE_PATTERNS:
        match = pattern.search(message)
        if match:
            return factory(match)
    return violation.unclassified()


def handle_integrity_errors(
    method: Callable[P, Coroutine[Any, Any, R]],
) -> Callable[P, Coroutine[Any, Any, R]]:
    """Decorator that converts ``IntegrityError`` to a domain error.

    Apply to any async method that writes: a repository write, or a unit of
    work's flush and commit. The session scope already rolls back on
    exception; this decorator raises a :class:`~loom.core.errors.Conflict` or
    :class:`~loom.core.errors.SystemError` in place of the propagated
    ``IntegrityError``, with no cause and its context suppressed, so no
    traceback repeats the driver's text. Any other error propagates unchanged.

    Example::

        @handle_integrity_errors
        async def create(self, data: Struct) -> Output:
            async with self._session_scope(write=True) as session:
                ...
    """

    @wraps(method)
    async def _wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return await method(*args, **kwargs)
        except IntegrityError as exc:
            raise classify_integrity_error(exc) from None

    return _wrapper
