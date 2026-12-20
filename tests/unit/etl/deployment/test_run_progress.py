"""What the next attempt of a run learns from its progress."""

from __future__ import annotations

from datetime import UTC, datetime

from loom.etl.deployment import RunProgress, StepProgress
from loom.etl.lineage._records import RunStatus

_BEFORE = datetime(2024, 1, 1, 12, tzinfo=UTC)


def _progress(*steps: StepProgress) -> RunProgress:
    return RunProgress(run_key="orders-2024-01-01", steps=steps, updated_at=_BEFORE)


def test_only_the_steps_that_succeeded_are_completed() -> None:
    progress = _progress(
        StepProgress(step="Extract", status=RunStatus.SUCCESS),
        StepProgress(step="Publish", status=RunStatus.FAILED, error="timeout"),
    )

    assert progress.completed_steps == {"Extract"}


def test_a_step_that_ends_is_added_and_the_others_stay() -> None:
    before = _progress(StepProgress(step="Extract", status=RunStatus.SUCCESS))

    after = before.with_step("Publish", RunStatus.FAILED, error="timeout")

    assert after.steps == (
        StepProgress(step="Extract", status=RunStatus.SUCCESS),
        StepProgress(step="Publish", status=RunStatus.FAILED, error="timeout"),
    )
    assert after.run_key == before.run_key
    assert after.updated_at > before.updated_at
    assert len(before.steps) == 1


def test_a_step_that_runs_again_replaces_its_last_result() -> None:
    failed = _progress(StepProgress(step="Extract", status=RunStatus.FAILED, error="timeout"))

    assert failed.with_step("Extract", RunStatus.SUCCESS).steps == (
        StepProgress(step="Extract", status=RunStatus.SUCCESS),
    )
