"""An integrity violation becomes loom's error, named by the driver's names, never its values."""

from __future__ import annotations

import sqlite3
import traceback

import pytest
from sqlalchemy.exc import IntegrityError

from loom.core.errors import Conflict, SystemError
from loom.stores.sqlalchemy.integrity import classify_integrity_error, translate_integrity_errors

ROW_VALUE = "row-value-4242"


class _Diagnostic:
    column_name = "name"
    constraint_name = "assets_name_key"
    table_name = "assets"
    message_detail = f"Key (owner_id)=({ROW_VALUE}) is not present in table owners."


class IntegrityConstraintViolationError(_Diagnostic, Exception):
    """Named as asyncpg's error, which SQLAlchemy's adapter carries as the cause."""


class _AsyncpgError(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__(ROW_VALUE)
        self.sqlstate = sqlstate
        self.__cause__ = IntegrityConstraintViolationError(f"Failing row contains ({ROW_VALUE})")


class _PsycopgError(Exception):
    diag = _Diagnostic()

    def __init__(self, pgcode: str) -> None:
        super().__init__(ROW_VALUE)
        self.pgcode = pgcode


class _BareError(Exception):
    sqlstate = "23502"


def _integrity(orig: Exception) -> IntegrityError:
    return IntegrityError("INSERT INTO assets", {"name": ROW_VALUE}, orig)


class TestClassifyIntegrityError:
    @pytest.mark.parametrize("driver", [_AsyncpgError, _PsycopgError], ids=["asyncpg", "psycopg"])
    @pytest.mark.parametrize(
        ("sqlstate", "message"),
        [
            ("23503", "A referenced entity does not exist (assets_name_key)."),
            ("23505", "A record with these values already exists (assets_name_key)."),
            ("23502", "Field 'name' is required."),
            ("23514", "Value violates check constraint (assets_name_key)."),
        ],
        ids=["foreign-key", "unique", "not-null", "check"],
    )
    def test_a_conflict_names_the_schema_object_and_no_value(
        self, driver: type[Exception], sqlstate: str, message: str
    ) -> None:
        error = classify_integrity_error(_integrity(driver(sqlstate)))

        assert (type(error), error.message) == (Conflict, message)

    @pytest.mark.parametrize(
        ("driver_message", "message"),
        [
            ("FOREIGN KEY constraint failed", "A referenced entity does not exist."),
            (
                "UNIQUE constraint failed: assets.name",
                "A record with these values already exists (assets.name).",
            ),
            ("NOT NULL constraint failed: assets.name", "Field 'assets.name' is required."),
            (
                "CHECK constraint failed: positive_size",
                "Value violates check constraint (positive_size).",
            ),
        ],
        ids=["foreign-key", "unique", "not-null", "check"],
    )
    def test_a_sqlite_conflict_names_what_its_message_names(
        self, driver_message: str, message: str
    ) -> None:
        error = classify_integrity_error(_integrity(sqlite3.IntegrityError(driver_message)))

        assert (type(error), error.message) == (Conflict, message)

    def test_a_driver_exposing_no_column_reports_unknown(self) -> None:
        error = classify_integrity_error(_integrity(_BareError()))

        assert error.message == "Field 'unknown' is required."

    def test_an_unclassified_violation_names_every_schema_name_and_the_driver(self) -> None:
        error = classify_integrity_error(_integrity(_AsyncpgError("23P01")))

        assert (type(error), error.message) == (
            SystemError,
            "Database integrity violation (SQLSTATE 23P01, table assets, "
            "column name, constraint assets_name_key, driver IntegrityConstraintViolationError)",
        )


class TestTranslateIntegrityErrors:
    async def test_the_raised_conflict_traceback_repeats_no_driver_text(self) -> None:
        @translate_integrity_errors()
        async def write() -> None:
            raise _integrity(_AsyncpgError("23505"))

        with pytest.raises(Conflict) as raised:
            await write()

        assert ROW_VALUE not in "".join(traceback.format_exception(raised.value))
