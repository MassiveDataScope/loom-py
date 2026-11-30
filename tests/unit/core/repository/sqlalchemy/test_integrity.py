"""An integrity violation becomes loom's error, named by the driver's names, never its values."""

from __future__ import annotations

import traceback

import pytest
from sqlalchemy.exc import DataError, IntegrityError

from loom.core.errors import Conflict, SystemError
from loom.stores.sqlalchemy.integrity import translate_integrity_errors
from tests.helpers.driver_errors import ROW_VALUE, is_raised_unchained, sqlite_integrity_error

CONSTRAINT = "assets_name_key"


class _Diagnostic:
    column_name = "name"
    table_name = "assets"
    message_detail = f"Key (owner_id)=({ROW_VALUE}) is not present in table owners."

    def __init__(self, constraint_name: str) -> None:
        self.constraint_name = constraint_name


class IntegrityConstraintViolationError(_Diagnostic, Exception):
    """Named as asyncpg's error, which SQLAlchemy's adapter carries as the cause."""


class _AsyncpgError(Exception):
    def __init__(self, sqlstate: str, constraint: str = CONSTRAINT) -> None:
        super().__init__(ROW_VALUE)
        self.sqlstate = sqlstate
        self.__cause__ = IntegrityConstraintViolationError(constraint)


class _PsycopgError(Exception):
    def __init__(self, pgcode: str, constraint: str = CONSTRAINT) -> None:
        super().__init__(ROW_VALUE)
        self.pgcode = pgcode
        self.diag = _Diagnostic(constraint)


def _integrity(orig: Exception) -> IntegrityError:
    return IntegrityError("INSERT INTO assets", {"name": ROW_VALUE}, orig)


async def _translated(error: Exception) -> BaseException:
    """What leaves ``translate_integrity_errors()`` when *error* is raised inside it."""
    with pytest.raises(Exception) as raised:
        async with translate_integrity_errors():
            raise error
    return raised.value


def _unchained(error: BaseException) -> tuple[type[BaseException], str, bool]:
    """The error's type and message, and whether it is raised without its driver cause."""
    return type(error), getattr(error, "message", ""), is_raised_unchained(error)


class TestTranslateIntegrityErrors:
    @pytest.mark.parametrize("driver", [_AsyncpgError, _PsycopgError], ids=["asyncpg", "psycopg"])
    @pytest.mark.parametrize(
        ("sqlstate", "constraint", "message"),
        [
            ("23503", CONSTRAINT, "A referenced entity does not exist (assets_name_key)."),
            ("23505", CONSTRAINT, "A record with these values already exists (assets_name_key)."),
            ("23502", "", "A required field is missing (name)."),
            ("23514", CONSTRAINT, "Value violates check constraint (assets_name_key)."),
        ],
        ids=["foreign-key", "unique", "not-null", "check"],
    )
    async def test_a_postgres_conflict_names_the_schema_object_unchained(
        self, driver: type[Exception], sqlstate: str, constraint: str, message: str
    ) -> None:
        error = await _translated(_integrity(driver(sqlstate, constraint)))

        assert _unchained(error) == (Conflict, message, True)

    @pytest.mark.parametrize(
        ("errorname", "message"),
        [
            ("SQLITE_CONSTRAINT_FOREIGNKEY", "A referenced entity does not exist."),
            ("SQLITE_CONSTRAINT_UNIQUE", "A record with these values already exists."),
            ("SQLITE_CONSTRAINT_PRIMARYKEY", "A record with these values already exists."),
            ("SQLITE_CONSTRAINT_ROWID", "A record with these values already exists."),
            ("SQLITE_CONSTRAINT_NOTNULL", "A required field is missing."),
            ("SQLITE_CONSTRAINT_CHECK", "Value violates check constraint."),
        ],
        ids=["foreign-key", "unique", "primary-key", "rowid", "not-null", "check"],
    )
    async def test_a_sqlite_conflict_is_read_from_its_result_code_unchained(
        self, errorname: str, message: str
    ) -> None:
        error = await _translated(_integrity(sqlite_integrity_error(errorname)))

        assert _unchained(error) == (Conflict, message, True)

    @pytest.mark.parametrize(
        ("orig", "message"),
        [
            (
                _AsyncpgError("23P01"),
                "Database integrity violation (SQLSTATE 23P01, table assets, column name, "
                "constraint assets_name_key, driver IntegrityConstraintViolationError)",
            ),
            (
                sqlite_integrity_error("SQLITE_CONSTRAINT_TRIGGER"),
                "Database integrity violation "
                "(driver IntegrityError, result code SQLITE_CONSTRAINT_TRIGGER)",
            ),
        ],
        ids=["postgres", "sqlite"],
    )
    async def test_an_unclassified_violation_names_what_the_driver_names_unchained(
        self, orig: Exception, message: str
    ) -> None:
        error = await _translated(_integrity(orig))

        assert _unchained(error) == (SystemError, message, True)

    async def test_an_error_other_than_an_integrity_violation_passes_unchanged(self) -> None:
        data_error = DataError("INSERT INTO assets", {"name": ROW_VALUE}, ValueError(ROW_VALUE))

        error = await _translated(data_error)

        assert error is data_error

    async def test_a_decorated_function_s_traceback_repeats_no_driver_text(self) -> None:
        @translate_integrity_errors()
        async def write() -> None:
            raise _integrity(_AsyncpgError("23505"))

        with pytest.raises(Conflict) as raised:
            await write()

        assert ROW_VALUE not in "".join(traceback.format_exception(raised.value))
