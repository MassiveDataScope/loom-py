"""Run params fixtures for the SQL and shared predicate tests."""

from datetime import date

import pytest

from loom.testing import make
from tests.unit.etl.sql.doubles import RunDateCountriesFrozenParams, SqlParams

_COUNTRIES = ("ES", "FR")


@pytest.fixture
def predicate_run_params() -> RunDateCountriesFrozenParams:
    """Supply the date and collection resolved by the dialect tests."""
    return make(RunDateCountriesFrozenParams, run_date=date(2024, 3, 1), countries=_COUNTRIES)


@pytest.fixture
def sql_run_params() -> SqlParams:
    """Supply values interpolated by SQL templates and predicates."""
    return make(SqlParams, run_date=date(2024, 1, 15), countries=_COUNTRIES, active=True)
