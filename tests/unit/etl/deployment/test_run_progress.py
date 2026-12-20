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
    launch="first",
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
        ("completed_at", "launch", "resume", "continues"),
        [
            pytest.param(None, "second", True, True, id="steps-left"),
            pytest.param(None, "first", False, False, id="steps-left-no-resume"),
            pytest.param(_NOON, "second", True, False, id="done-other-launch"),
            pytest.param(_NOON, None, True, False, id="done-no-launch"),
            pytest.param(_NOON, "first", True, True, id="done-same-launch"),
        ],
    )
    def test_an_attempt_continues_the_stored_run_or_opens_a_new_one(
        self, completed_at: datetime | None, launch: str | None, resume: bool, continues: bool
    ) -> None:
        stored = make(
            RunProgress,
            run_id="run-1",
            number=2,
            launch="first",
            completed_at=completed_at,
            steps=(_EXTRACTED,),
            revision="r7",
        )

        claimed = RunProgress.claim(
            stored, "orders", now=_NOON, lease=_LEASE, launch=launch, resume=resume
        )

        assert (claimed.run_id == "run-1") is continues
        assert (claimed.number, claimed.steps) == ((3, (_EXTRACTED,)) if continues else (1, ()))
        assert (claimed.launch, claimed.revision) == (launch, "r7")

    def test_a_done_launch_without_a_name_is_not_taken_for_another_without_one(self) -> None:
        stored = make(RunProgress, run_id="run-1", launch=None, completed_at=_NOON)

        assert RunProgress.claim(stored, "orders", now=_NOON, lease=_LEASE).run_id != "run-1"

    def test_a_step_that_ends_is_added_and_renews_the_key(self) -> None:
        before = make(RunProgress, steps=(_EXTRACTED,), deadline=_NOON)

        after = before.with_step("Publish", RunStatus.FAILED, now=_NOON, lease=_LEASE)

        assert after.steps == (_EXTRACTED, _UNPUBLISHED)
        assert after.deadline == datetime(2024, 1, 1, 12, 1, tzinfo=UTC)
        assert before.steps == (_EXTRACTED,)

    def test_a_step_that_runs_again_replaces_its_last_result(self) -> None:
        again = _STARTED.with_step("Publish", RunStatus.SUCCESS, now=_NOON, lease=_LEASE)

        assert again.completed_steps == {"Extract", "Publish"}
        assert len(again.steps) == 2

    @pytest.mark.parametrize(("record", "field"), [(_STARTED, "steps"), (_EXTRACTED, "status")])
    def test_what_is_recorded_cannot_be_changed(self, record: object, field: str) -> None:
        with pytest.raises(AttributeError):
            setattr(record, field, None)
