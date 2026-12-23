"""A sales pipeline over one fan-in temp, and what runs it on any engine."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.etl.declarative.source import FromTable, FromTemp
from loom.etl.declarative.target import IntoTable, IntoTemp
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from loom.etl.runner import ETLRunner, RunAttempt
from loom.etl.temp import TempIO, TempScope, TempStore
from loom.etl.testing import InMemorySourceReader, InMemoryTargetWriter
from loom.testing import make
from tests.unit.etl.doubles import OrdersStagingAStep, RunDateIgnoredParams


@dataclass(frozen=True)
class StoreBackend:
    """How to open the I/O of an engine, build one of its frames and read the rows back."""

    open_io: Callable[[], TempIO]
    frame: Callable[[list[dict[str, Any]]], Any]
    rows: Callable[[Any], list[dict[str, Any]]]


class StoreSalesStep(ETLStep[RunDateIgnoredParams]):
    store = FromTable("raw.store_sales")
    target = IntoTemp("sales", scope=TempScope.RUN_KEY, is_fan_in=True)

    def execute(self, params: RunDateIgnoredParams, *, store: Any) -> Any:  # type: ignore[override]
        return store


class WebSalesStep(ETLStep[RunDateIgnoredParams]):
    web = FromTable("raw.web_sales")
    target = IntoTemp("sales", scope=TempScope.RUN_KEY, is_fan_in=True)

    def execute(self, params: RunDateIgnoredParams, *, web: Any) -> Any:  # type: ignore[override]
        return web


class AllSalesStep(ETLStep[RunDateIgnoredParams]):
    sales = FromTemp("sales")
    target = IntoTable("mart.sales").replace()

    def execute(self, params: RunDateIgnoredParams, *, sales: Any) -> Any:  # type: ignore[override]
        return sales


class SalesProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [OrdersStagingAStep, StoreSalesStep, WebSalesStep, AllSalesStep]


class SalesPipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [SalesProcess]


class RowsWriter(InMemoryTargetWriter):
    """Reads the rows of each frame as it is written, or refuses it while *down*."""

    def __init__(self, rows: Callable[[Any], list[dict[str, Any]]]) -> None:
        super().__init__()
        self._rows = rows
        self.down = False
        self.tables: list[list[dict[str, Any]]] = []

    def write(self, frame: Any, *args: Any, **kwargs: Any) -> None:
        if self.down:
            raise InvalidType("the table is down")
        self.tables.append(sorted(self._rows(frame), key=lambda row: row["id"]))


class SalesRuns:
    """Runs the sales steps of one run key over one temp root, one attempt after another."""

    STEPS = ("StoreSalesStep", "WebSalesStep", "AllSalesStep")

    def __init__(self, root: Path, backend: StoreBackend) -> None:
        self._backend = backend
        self._writer = RowsWriter(backend.rows)
        self._store = TempStore(str(root), backend.open_io())

    @staticmethod
    def first() -> RunAttempt:
        """A new run of the key."""
        return RunAttempt.first(run_key="sales-2026")

    def run(
        self,
        attempt: RunAttempt,
        *,
        store: list[dict[str, Any]],
        web: list[dict[str, Any]],
        include: tuple[str, ...] = STEPS,
    ) -> list[dict[str, Any]]:
        """Run one attempt and return the rows it left in the table."""
        rows = {"store": store, "web": web, "orders": [{"id": 0}]}
        reader = InMemorySourceReader({k: self._backend.frame(v) for k, v in rows.items()})
        ETLRunner(reader, self._writer, temp_store=self._store).run(
            SalesPipeline, make(RunDateIgnoredParams), include=include, attempt=attempt
        )
        return self._writer.tables[-1]

    def fail(
        self,
        attempt: RunAttempt,
        *,
        store: list[dict[str, Any]],
        web: list[dict[str, Any]],
        include: tuple[str, ...] = STEPS,
    ) -> None:
        """Run one attempt whose temps are written and whose table cannot be."""
        self._writer.down = True
        with pytest.raises(InvalidType, match="the table is down"):
            self.run(attempt, store=store, web=web, include=include)
        self._writer.down = False
