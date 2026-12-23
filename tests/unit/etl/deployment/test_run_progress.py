"""Who may take a run key, and what its next attempt learns from the progress."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from loom.etl.deployment import RunProgress, StepProgress
from loom.etl.lineage._records import RunStatus
from loom.testing import make

_NOON = datetime(2024, 1, 1, 12, tzinfo=UTC)
_LEASE = timedelta(minutes=1)
_EXTRACTED = make(StepProgress, step="Extract", status=RunStatus.SUCCESS)
_UNPUBLISHED = make(StepProgress, step="Publish", status=RunStatus.FAILED)
_STARTED = make(
    RunProgress,
    run_key="orders-2024-01-01",
    run_id="run-1",
    attempt_id="attempt-2",
    number=2,
    launches=("first",),
    deadline=None,
    completed_at=None,
    steps=(_EXTRACTED, _UNPUBLISHED),
    revision="r7",
)


class TestRunProgress:
    def test_only_the_steps_that_succeeded_are_completed(self) -> None:
        assert _STARTED.completed_steps == {"Extract"}

    @pytest.mark.parametrize(
        ("deadline", "held"),
        [
            pytest.param(_NOON + _LEASE, True, id="before-the-deadline"),
            pytest.param(_NOON, False, id="at-the-deadline"),
            pytest.param(None, False, id="released"),
        ],
    )
    def test_a_key_is_held_until_its_deadline(self, deadline: datetime | None, held: bool) -> None:
        assert make(RunProgress, deadline=deadline).is_held(_NOON) is held

    def test_the_first_attempt_of_a_key_holds_it_and_has_no_steps(self) -> None:
        claimed = RunProgress.claim(None, "orders-2024-01-01", now=_NOON, lease=_LEASE)

        assert (claimed.run_key, claimed.number, claimed.steps) == ("orders-2024-01-01", 1, ())
        assert claimed.deadline == datetime(2024, 1, 1, 12, 1, tzinfo=UTC)
        assert claimed.revision is None

    @pytest.mark.parametrize(
        ("completed_at", "resume", "number", "steps", "launches"),
        [
            pytest.param(None, True, 3, (_EXTRACTED,), ("first", "second"), id="steps-left"),
            pytest.param(None, False, 1, (), ("second",), id="does-not-resume"),
            pytest.param(_NOON, True, 1, (), ("second",), id="completed"),
        ],
    )
    def test_an_attempt_continues_the_stored_run_or_opens_a_new_one(
        self,
        completed_at: datetime | None,
        resume: bool,
        number: int,
        steps: tuple[StepProgress, ...],
        launches: tuple[str, ...],
    ) -> None:
        stored = make(
            RunProgress,
            run_key="orders",
            run_id="run-1",
            number=2,
            launches=("first",),
            completed_at=completed_at,
            steps=(_EXTRACTED,),
            revision="r7",
        )

        claimed = RunProgress.claim(
            stored, "orders", now=_NOON, lease=_LEASE, launch="second", resume=resume
        )

        assert (claimed.run_id == "run-1") is (number == 3)
        assert (claimed.number, claimed.steps, claimed.launches) == (number, steps, launches)
        assert (claimed.completed_at, claimed.revision) == (None, "r7")

    @pytest.mark.parametrize(
        ("completed_at", "launch", "done"),
        [
            pytest.param(_NOON, "first", True, id="worked-on-it"),
            pytest.param(_NOON, "other", False, id="another"),
            pytest.param(_NOON, None, False, id="no-name"),
            pytest.param(None, "first", False, id="steps-left"),
        ],
    )
    def test_a_completed_run_is_known_to_the_launches_that_worked_on_it(
        self, completed_at: datetime | None, launch: str | None, done: bool
    ) -> None:
        stored = make(RunProgress, launches=("first", "second"), completed_at=completed_at)

        assert stored.is_completed_for(launch) is done

    def test_a_step_that_ends_is_added_and_the_others_stay(self) -> None:
        before = make(RunProgress, steps=(_EXTRACTED,))

        after = before.with_step("Publish", RunStatus.FAILED, now=_NOON)

        assert after.steps == (_EXTRACTED, _UNPUBLISHED)
        assert before.steps == (_EXTRACTED,)

    def test_a_step_that_runs_again_replaces_its_last_result(self) -> None:
        again = _STARTED.with_step("Publish", RunStatus.SUCCESS, now=_NOON)

        assert again.completed_steps == {"Extract", "Publish"}
        assert len(again.steps) == 2
