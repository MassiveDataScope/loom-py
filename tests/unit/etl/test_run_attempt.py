"""A run keeps its identity while each attempt of it gets its own."""

from __future__ import annotations

from uuid import UUID

import pytest

from loom.core.errors import InvalidValue
from loom.etl._run_attempt import _RunKey
from loom.etl.runner import RunAttempt


class TestRunAttempt:
    def test_the_first_attempt_opens_a_run_with_time_ordered_ids(self) -> None:
        first = RunAttempt.first(run_key="orders-2024-01-01")

        assert (first.number, first.run_key) == (1, "orders-2024-01-01")
        assert first.run_id != first.attempt_id
        assert {UUID(first.run_id).version, UUID(first.attempt_id).version} == {7}

    def test_the_next_attempt_changes_only_its_id_and_number(self) -> None:
        first = RunAttempt.first(run_key="orders-2024-01-01")

        second = first.next_attempt()

        assert (second.run_id, second.run_key) == (first.run_id, first.run_key)
        assert second.attempt_id != first.attempt_id
        assert second.number == 2

    def test_a_run_key_that_breaks_the_rule_is_refused(self) -> None:
        with pytest.raises(InvalidValue, match="run_key is refused"):
            RunAttempt.first(run_key="Sales")


class TestRunKey:
    @pytest.mark.parametrize(
        "key",
        [
            pytest.param("orders_2024-01-01", id="plain"),
            pytest.param("a" * 255, id="255-chars"),
        ],
    )
    def test_a_key_of_the_rule_is_kept_as_given(self, key: str) -> None:
        assert _RunKey(key) == key

    @pytest.mark.parametrize(
        "key",
        [
            pytest.param("", id="empty"),
            pytest.param("a" * 256, id="256-chars"),
            pytest.param("Sales", id="upper-case"),
            pytest.param("orders.2024", id="dot"),
            pytest.param("orders/2024", id="slash"),
            pytest.param("orders\n", id="newline"),
            pytest.param("café", id="non-ascii"),
        ],
    )
    def test_a_key_that_breaks_the_rule_is_refused_with_the_rule(self, key: str) -> None:
        with pytest.raises(InvalidValue) as refused:
            _RunKey(key)

        assert str(refused.value) == (
            "run_key is refused: a run key is 1 to 255 lower-case ASCII letters, digits, "
            "'-' and '_'."
        )
