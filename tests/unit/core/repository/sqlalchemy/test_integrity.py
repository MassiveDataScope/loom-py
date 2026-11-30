"""``classify_integrity_error`` names a violation by the driver's names, never its values."""

from __future__ import annotations

import traceback

import pytest
from sqlalchemy.exc import IntegrityError

from loom.core.errors import Conflict, SystemError
from loom.stores.sqlalchemy.integrity import classify_integrity_error, handle_integrity_errors

ROW_VALUE = "row-value-4242"


class _Names(Exception):
    column_name = "name"
    constraint_name = "assets_name_key"
    table_name = "assets"
    message_detail = f"Key (owner_id)=({ROW_VALUE}) is not present in table owners."


class _AsyncpgError(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__(ROW_VALUE)
        self.sqlstate = sqlstate
        self.__cause__ = _Names(f"DETAIL: Failing row contains ({ROW_VALUE})")


class _PsycopgError(Exception):
    diag = _Names()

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

    def test_a_driver_exposing_no_column_reports_unknown(self) -> None:
        error = classify_integrity_error(_integrity(_BareError()))

        assert error.message == "Field 'unknown' is required."

    def test_an_unclassified_violation_names_every_schema_name_and_the_driver(self) -> None:
        error = classify_integrity_error(_integrity(_AsyncpgError("23P01")))

        assert (type(error), error.message) == (
            SystemError,
            "Database integrity violation (SQLSTATE 23P01, table assets, "
            "column name, constraint assets_name_key, driver _Names)",
        )


async def test_the_raised_conflict_traceback_repeats_no_driver_text() -> None:
    @handle_integrity_errors
    async def write() -> None:
        raise _integrity(_AsyncpgError("23505"))

    with pytest.raises(Conflict) as raised:
        await write()

    assert ROW_VALUE not in "".join(traceback.format_exception(raised.value))
