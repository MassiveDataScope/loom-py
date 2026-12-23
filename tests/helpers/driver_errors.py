"""Driver errors that quote a row value, to prove loom's errors and logs never repeat it."""

from __future__ import annotations

import sqlite3
from typing import Final

ROW_VALUE: Final = "row-value-4242"
"""A value the driver's own text quotes; no loom error, message or log record may carry it."""


def sqlite_integrity_error(errorname: str) -> sqlite3.IntegrityError:
    """The ``sqlite3`` error for the extended result code *errorname*, its message quoting a row."""
    error = sqlite3.IntegrityError(f"constraint failed: {ROW_VALUE}")
    error.sqlite_errorname = errorname
    return error


def is_raised_unchained(error: BaseException) -> bool:
    """Whether *error* was raised ``from None``: no cause, and its context suppressed."""
    return error.__cause__ is None and error.__suppress_context__
