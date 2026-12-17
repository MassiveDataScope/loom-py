"""Shared fixtures for the ETL pipeline tests."""

from __future__ import annotations

from datetime import date

import pytest

from loom.testing import make
from tests.unit.etl.doubles import RunDateCountriesParams


@pytest.fixture
def run_params() -> RunDateCountriesParams:
    return make(RunDateCountriesParams, run_date=date(2024, 1, 5), countries=("ES", "FR"))
