"""seed_rows, rows and assert_rows: tests written from the models, typed by them."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import msgspec
import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("deltalake")

from loom.core.errors import InvalidType, InvalidUse, InvalidValue  # noqa: E402
from loom.etl.testing import PolarsStepRunner  # noqa: E402
from loom.etl.testing._model_rows import ModelRows  # noqa: E402
from loom.etl.testing.spark import SparkStepRunner  # noqa: E402
from loom.testing import make  # noqa: E402
from tests.unit.etl.models import CamelEntity, Order  # noqa: E402
from tests.unit.etl.testing.models import (  # noqa: E402
    CustomerTotal,
    EchoVisitors,
    Since,
    Tier,
    TotalCustomers,
    Visitor,
)

DAY = datetime(2026, 1, 2, tzinfo=UTC)
SINCE = Since(since=DAY)


def _order(order_id: str, amount: str) -> Order:
    return make(Order, order_id=order_id, customer_id="c1", amount=Decimal(amount), placed_at=DAY)


@pytest.fixture
def delta_runner(tmp_path: Path) -> PolarsStepRunner:
    return PolarsStepRunner(delta_root=tmp_path)


@pytest.fixture(params=["captured", "delta"])
def runner(request: pytest.FixtureRequest, tmp_path: Path) -> PolarsStepRunner:
    return PolarsStepRunner(delta_root=tmp_path if request.param == "delta" else None)


@pytest.fixture(params=["captured", "delta", pytest.param("spark", marks=pytest.mark.spark)])
def rows_runner(
    request: pytest.FixtureRequest, tmp_path: Path
) -> PolarsStepRunner | SparkStepRunner:
    if request.param == "spark":
        return SparkStepRunner(request.getfixturevalue("spark"))
    return PolarsStepRunner(delta_root=tmp_path if request.param == "delta" else None)


class TestRowsContract:
    def test_a_model_round_trips_through_seed_run_and_rows_by_field_name(
        self, rows_runner: PolarsStepRunner | SparkStepRunner
    ) -> None:
        stop = CamelEntity(zip_code="28001", seen_at=DAY)
        visitor = make(
            Visitor, tier=Tier.GOLD, home=stop, stops=[stop], extras={"vip": True}, note=None
        )

        result = rows_runner.seed_rows(visitor).run(EchoVisitors, SINCE)

        assert result.rows(Visitor) == [visitor]


class TestRunWithSeededRows:
    def test_the_total_of_the_seeded_orders_is_the_model_row(
        self, runner: PolarsStepRunner
    ) -> None:
        runner.seed_rows(_order("o1", "10"), _order("o2", "12"))

        result = runner.run(TotalCustomers, SINCE)

        result.assert_rows(make(CustomerTotal, customer_id="c1", spent=Decimal("22"), orders=2))


class TestSeedRows:
    def test_a_key_given_twice_is_refused_naming_model_and_key(
        self, runner: PolarsStepRunner
    ) -> None:
        order = _order("o1", "1")
        duplicate = _order("o1", "2")

        with pytest.raises(InvalidValue, match=r"Order repeats the key \{'order_id': 'o1'\}"):
            runner.seed_rows(order, duplicate)


class TestAssertRows:
    @pytest.mark.parametrize(
        ("expected", "message"),
        [
            pytest.param([("o1", "10")], "unexpected", id="extra-row"),
            pytest.param([("o1", "10"), ("o2", "13")], "missing", id="changed-column"),
        ],
    )
    def test_a_different_row_set_fails_naming_the_difference(
        self, delta_runner: PolarsStepRunner, expected: list[tuple[str, str]], message: str
    ) -> None:
        delta_runner.seed_rows(_order("o1", "10"), _order("o2", "12"))
        result = delta_runner.table("sales.order")
        expected_rows = [_order(*row) for row in expected]

        with pytest.raises(AssertionError, match=message):
            result.assert_rows(*expected_rows)

    def test_the_order_of_the_rows_does_not_matter(self, delta_runner: PolarsStepRunner) -> None:
        delta_runner.seed_rows(_order("o1", "10"), _order("o2", "12"))

        delta_runner.table("sales.order").assert_rows(_order("o2", "12"), _order("o1", "10"))

    def test_rows_of_two_models_are_refused(self, delta_runner: PolarsStepRunner) -> None:
        result = delta_runner.seed_rows(_order("o1", "1")).table("sales.order")
        order = _order("o1", "1")
        total = make(CustomerTotal)

        with pytest.raises(InvalidUse, match="exactly one model"):
            result.assert_rows(order, total)


class _PlainLedger:
    __tablename__ = "acme.ledger"
    amount: int


class _PlainPayload:
    __tablename__ = "acme.payloads"
    payload: dict[str, Any]


class TestDecodeModel:
    def test_rows_of_a_model_that_is_not_a_struct_are_refused(self) -> None:
        rows = ModelRows(_PlainLedger)
        frame = pl.DataFrame({"amount": [1]})

        with pytest.raises(InvalidType, match="_PlainLedger is not one"):
            rows.instances_in(frame)

    def test_an_empty_frame_of_a_model_that_is_not_a_struct_has_no_rows(self) -> None:
        empty = pl.DataFrame({"amount": pl.Series([], dtype=pl.Int64)})

        assert ModelRows(_PlainLedger).instances_in(empty) == []

    def test_a_malformed_json_value_fails_before_the_model_check(self) -> None:
        rows = ModelRows(_PlainPayload)
        frame = pl.DataFrame({"payload": ["{"]})

        with pytest.raises(msgspec.DecodeError):
            rows.instances_in(frame)
