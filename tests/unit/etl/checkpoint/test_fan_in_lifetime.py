"""What a fan-in intermediate holds when its run key is tried again or used again."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.etl import (
    CheckpointScope,
    ETLPipeline,
    ETLProcess,
    ETLRunner,
    ETLStep,
    FromTable,
    FromTemp,
    IntoTable,
    IntoTemp,
    RunAttempt,
)
from loom.etl.checkpoint import CheckpointStore
from loom.etl.testing import InMemorySourceReader, InMemoryTargetWriter
from tests.unit.etl.checkpoint.conftest import StoreBackend
from tests.unit.etl.doubles import RunDateIgnoredParams


class StoreSalesStep(ETLStep[RunDateIgnoredParams]):
    store = FromTable("raw.store_sales")
    target = IntoTemp("sales", scope=CheckpointScope.RUN_KEY, is_fan_in=True)

    def execute(self, params: RunDateIgnoredParams, *, store: Any) -> Any:  # type: ignore[override]
        return store


class WebSalesStep(ETLStep[RunDateIgnoredParams]):
    web = FromTable("raw.web_sales")
    target = IntoTemp("sales", scope=CheckpointScope.RUN_KEY, is_fan_in=True)

    def execute(self, params: RunDateIgnoredParams, *, web: Any) -> Any:  # type: ignore[override]
        return web


class AllSalesStep(ETLStep[RunDateIgnoredParams]):
    sales = FromTemp("sales")
    target = IntoTable("mart.sales").replace()

    def execute(self, params: RunDateIgnoredParams, *, sales: Any) -> Any:  # type: ignore[override]
        return sales


class SalesProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [StoreSalesStep, WebSalesStep, AllSalesStep]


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
    """Runs the sales pipeline over one checkpoint root, one attempt after another."""

    def __init__(self, root: Path, backend: StoreBackend) -> None:
        self._root = str(root)
        self._backend = backend
        self._writer = RowsWriter(backend.rows)
        self.restart()

    def restart(self) -> None:
        """Continue in a new process, which remembers nothing of the earlier ones."""
        self._store = CheckpointStore(self._root, self._backend.open_io())

    def run(
        self,
        attempt: RunAttempt,
        *,
        store: list[dict[str, Any]],
        web: list[dict[str, Any]],
        include: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Run one attempt and return the rows it left in the table."""
        frames = {"store": self._backend.frame(store), "web": self._backend.frame(web)}
        runner = ETLRunner(InMemorySourceReader(frames), self._writer, checkpoint_store=self._store)
        params = RunDateIgnoredParams(run_date=date(2026, 1, 1))
        runner.run(SalesPipeline, params, include=include, attempt=attempt)
        return self._writer.tables[-1]

    def fail(
        self, attempt: RunAttempt, *, store: list[dict[str, Any]], web: list[dict[str, Any]]
    ) -> None:
        """Run one attempt whose writers finish and whose table cannot be written."""
        self._writer.down = True
        with pytest.raises(InvalidType, match="the table is down"):
            self.run(attempt, store=store, web=web)
        self._writer.down = False


@pytest.fixture
def runs(tmp_path: Path, backend: StoreBackend) -> SalesRuns:
    return SalesRuns(tmp_path, backend)


class TestFanInOfARunKey:
    @pytest.mark.parametrize(
        "include",
        [
            pytest.param(None, id="every-writer"),
            pytest.param(["WebSalesStep", "AllSalesStep"], id="one-writer"),
        ],
    )
    def test_a_writer_that_runs_again_replaces_its_own_rows(
        self, runs: SalesRuns, include: list[str] | None
    ) -> None:
        failed = RunAttempt.first(run_key="sales-2026")
        runs.fail(failed, store=[{"id": 1}], web=[{"id": 2}])

        rows = runs.run(failed.next_attempt(), store=[{"id": 1}], web=[{"id": 3}], include=include)

        assert rows == [{"id": 1}, {"id": 3}]

    def test_a_new_run_of_the_key_takes_its_own_columns(self, runs: SalesRuns) -> None:
        runs.run(RunAttempt.first(run_key="sales-2026"), store=[{"id": 1}], web=[{"id": 2}])

        rows = runs.run(
            RunAttempt.first(run_key="sales-2026"),
            store=[{"id": 1, "shop": "north"}],
            web=[{"id": 2, "shop": "web"}],
        )

        assert rows == [{"id": 1, "shop": "north"}, {"id": 2, "shop": "web"}]

    def test_a_writer_that_runs_again_in_a_new_process_leaves_the_columns_of_both(
        self, runs: SalesRuns
    ) -> None:
        failed = RunAttempt.first(run_key="sales-2026")
        web = [{"id": 2, "coupon": "none"}]
        runs.fail(failed, store=[{"id": 1}], web=web)
        runs.restart()

        rows = runs.run(
            failed.next_attempt(),
            store=[{"id": 1}],
            web=web,
            include=["WebSalesStep", "AllSalesStep"],
        )

        assert rows == [{"id": 1, "coupon": None}, {"id": 2, "coupon": "none"}]

    def test_a_new_run_of_the_key_ignores_what_a_failed_one_left(self, runs: SalesRuns) -> None:
        sales = {"store": [{"id": 1}], "web": [{"id": 2}]}
        runs.fail(RunAttempt.first(run_key="sales-2026"), **sales)

        rows = runs.run(
            RunAttempt.first(run_key="sales-2026"),
            **sales,
            include=["WebSalesStep", "AllSalesStep"],
        )

        assert rows == [{"id": 2}]

    def test_a_column_with_two_types_is_refused(self, runs: SalesRuns) -> None:
        first = RunAttempt.first(run_key="sales-2026")

        with pytest.raises(Exception, match="(?s)BIGINT.*STRING|'amount'.*Int64.*String"):
            runs.run(first, store=[{"id": 1, "amount": 5}], web=[{"id": 2, "amount": "5 EUR"}])
