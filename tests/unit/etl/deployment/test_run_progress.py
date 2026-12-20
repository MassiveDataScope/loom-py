"""What the next attempt of a run learns from its progress."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from loom.etl.deployment import RunProgress, StepProgress
from loom.etl.lineage._records import RunStatus
from loom.testing import make

_EXTRACTED = make(StepProgress, step="Extract", status=RunStatus.SUCCESS)
_UNPUBLISHED = make(StepProgress, step="Publish", status=RunStatus.FAILED)


class TestRunProgress:
    def test_only_the_steps_that_succeeded_are_completed(self) -> None:
        progress = make(RunProgress, steps=(_EXTRACTED, _UNPUBLISHED))

        assert progress.completed_steps == {"Extract"}

    def test_a_run_that_has_not_started_has_no_steps(self) -> None:
        progress = RunProgress.not_started("orders-2024-01-01")

        assert (progress.run_key, progress.steps) == ("orders-2024-01-01", ())

    def test_the_next_attempt_keeps_the_run_and_its_steps(self) -> None:
        failed = make(
            RunProgress, run_id="run-1", attempt_id="attempt-2", number=2, steps=(_EXTRACTED,)
        )

        following = failed.with_next_attempt()

        assert (following.run_id, following.number, following.steps) == ("run-1", 3, (_EXTRACTED,))
        assert following.attempt_id != "attempt-2"

    def test_a_step_that_ends_is_added_and_the_others_stay(self) -> None:
        before = make(
            RunProgress, steps=(_EXTRACTED,), updated_at=datetime(2024, 1, 1, 12, tzinfo=UTC)
        )

        after = before.with_step("Publish", RunStatus.FAILED)

        assert after.steps == (_EXTRACTED, _UNPUBLISHED)
        assert after.run_key == before.run_key
        assert after.updated_at > before.updated_at
        assert before.steps == (_EXTRACTED,)

    def test_a_step_that_runs_again_replaces_its_last_result(self) -> None:
        failed = make(RunProgress, steps=(_UNPUBLISHED,))

        assert failed.with_step("Publish", RunStatus.SUCCESS).steps == (
            make(StepProgress, step="Publish", status=RunStatus.SUCCESS),
        )

    @pytest.mark.parametrize(
        ("record", "field"), [(make(RunProgress, steps=()), "steps"), (_EXTRACTED, "status")]
    )
    def test_what_is_recorded_cannot_be_changed(self, record: object, field: str) -> None:
        with pytest.raises(AttributeError):
            setattr(record, field, None)
