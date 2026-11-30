"""Shared doubles for etl unit tests."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

from loom.core.model.redaction import Dsn
from loom.etl import ETLParams, ETLStep, FromTable, IntoTable
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import UpdateSpec, UpsertSpec
from loom.etl.storage import StorageLocator, TablePathConfig


def lake(root: str | Path) -> StorageLocator:
    """The storage locator of a lake at *root*: ``raw.orders`` lives at ``root/raw/orders``."""
    return StorageLocator.under(TablePathConfig(uri=Dsn(str(root))))


UPSERT = UpsertSpec(table_ref=TableRef("staging.out"), declared_keys=("id",))
"""An upsert on ``id``; tests vary it with :func:`dataclasses.replace`."""

UPDATE = UpdateSpec(table_ref=TableRef("staging.out"), declared_keys=("id",))
"""An update on ``id``; tests vary it with :func:`dataclasses.replace`."""


class RunDateETLParams(ETLParams):
    run_date: date


RUN_2024 = RunDateETLParams(run_date=date(2024, 1, 1))
"""The params of a run on 2024-01-01."""


class RunDateIgnoredParams(ETLParams):  # type: ignore[misc]
    run_date: date


class RunDateCountriesParams(ETLParams):  # type: ignore[misc]
    run_date: date
    countries: tuple[str, ...]


class OrdersStagingAStep(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.a").replace()

    def execute(self, params: RunDateIgnoredParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class OrdersStagingBStep(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.b").replace()

    def execute(self, params: RunDateIgnoredParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class OrdersStagingCStep(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.c").replace()

    def execute(self, params: RunDateIgnoredParams, *, orders: Any) -> Any:  # type: ignore[override]
        return orders
