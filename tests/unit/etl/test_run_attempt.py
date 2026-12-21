"""A run keeps its identity while each attempt of it gets its own."""

from __future__ import annotations

from uuid import UUID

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
