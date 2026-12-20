"""What a fan-in intermediate holds when its run key is tried again or used again."""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidType
from tests.unit.etl.temp.doubles import SalesRuns

_SALES = {"store": [{"id": 1}], "web": [{"id": 2}]}


class TestFanInOfARunKey:
    @pytest.mark.parametrize(
        "include",
        [SalesRuns.STEPS, ("WebSalesStep", "AllSalesStep")],
        ids=["every-writer", "one-writer"],
    )
    def test_a_writer_that_runs_again_replaces_its_own_rows(
        self, runs: SalesRuns, include: tuple[str, ...]
    ) -> None:
        failed = runs.first()
        runs.fail(failed, **_SALES)

        rows = runs.run(failed.next_attempt(), store=[{"id": 1}], web=[{"id": 3}], include=include)

        assert rows == [{"id": 1}, {"id": 3}]

    def test_a_new_run_of_the_key_takes_its_own_columns(self, runs: SalesRuns) -> None:
        runs.run(runs.first(), **_SALES)

        rows = runs.run(
            runs.first(), store=[{"id": 1, "shop": "north"}], web=[{"id": 2, "shop": "web"}]
        )

        assert rows == [{"id": 1, "shop": "north"}, {"id": 2, "shop": "web"}]

    def test_the_temp_has_the_columns_of_every_writer(self, runs: SalesRuns) -> None:
        rows = runs.run(runs.first(), store=[{"id": 1}], web=[{"id": 2, "loom_writer": "ana"}])

        assert rows == [{"id": 1, "loom_writer": None}, {"id": 2, "loom_writer": "ana"}]

    def test_a_column_with_two_types_is_refused(self, runs: SalesRuns) -> None:
        attempt = runs.first()

        with pytest.raises(InvalidType, match="'sales'.*'amount'"):
            runs.run(
                attempt,
                store=[{"id": 1, "amount": 5}],
                web=[{"id": 2, "amount": "5 EUR"}],
            )

    def test_a_new_run_without_every_writer_is_refused(self, runs: SalesRuns) -> None:
        runs.fail(runs.first(), **_SALES)
        attempt = runs.first()

        with pytest.raises(FileNotFoundError, match="'sales'.*StoreSalesStep"):
            runs.run(attempt, **_SALES, include=("WebSalesStep", "AllSalesStep"))

    def test_a_new_run_forgets_the_key_even_when_its_first_steps_do_not_use_the_temp(
        self, runs: SalesRuns
    ) -> None:
        runs.fail(runs.first(), **_SALES)
        fresh = runs.first()
        runs.fail(fresh, **_SALES, include=("OrdersStagingAStep",))
        retry = fresh.next_attempt()

        with pytest.raises(FileNotFoundError, match="'sales'.*StoreSalesStep"):
            runs.run(retry, **_SALES, include=("WebSalesStep", "AllSalesStep"))
