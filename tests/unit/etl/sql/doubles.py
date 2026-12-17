"""Run params for the SQL and shared predicate tests."""

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class RunDateCountriesFrozenParams:
    run_date: date
    countries: tuple[str, ...]


@dataclass(frozen=True)
class SqlParams(RunDateCountriesFrozenParams):
    active: bool
