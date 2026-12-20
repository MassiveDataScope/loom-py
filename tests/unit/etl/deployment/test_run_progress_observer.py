"""RunProgressObserver saves the progress as the steps of a run end."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.log_names import LogField
from loom.core.observability.event import LifecycleEvent, LifecycleStatus, Scope
from loom.etl.deployment import RunProgress, RunProgressObserver
from loom.etl.event import EtlEvent
from loom.etl.lineage._records import RunStatus
from tests.helpers.run_progress import RecordingProgressStore

_FAILED = LifecycleEvent.exception(
    scope=Scope.STEP, name="Orders", duration_ms=5.0, error=ValueError()
)


class _BusyLock:
    """Lock that another step takes first, while the caller waits for it."""

    def __init__(self) -> None:
        self.held = False
        self.ahead: list[Callable[[], None]] = []

    def __enter__(self) -> None:
        while self.ahead:
            self.ahead.pop()()
        self.held = True

    def __exit__(self, *_: object) -> None:
        self.held = False


class TestRunProgressObserver:
    def test_a_failed_save_is_logged_and_does_not_stop_the_run(
        self,
        recording_progress: RecordingProgressStore,
        empty_progress: RunProgress,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        def refuse() -> None:
            raise OSError("bucket unavailable")

        recording_progress.before_save = refuse

        RunProgressObserver(recording_progress, empty_progress).on_event(_FAILED)

        assert [(record.msg, getattr(record, LogField.STATUS)) for record in caplog.records] == [
            (EtlEvent.RUN_PROGRESS_SAVE_FAILED, "failed")
        ]

    def test_a_step_that_fails_is_saved_as_failed(
        self, recording_progress: RecordingProgressStore, empty_progress: RunProgress
    ) -> None:
        RunProgressObserver(recording_progress, empty_progress).on_event(_FAILED)

        (saved,) = recording_progress.saved
        assert [(step.step, step.status) for step in saved.steps] == [("Orders", RunStatus.FAILED)]

    def test_the_start_of_the_run_is_saved_before_any_step_ends(
        self, recording_progress: RecordingProgressStore, empty_progress: RunProgress
    ) -> None:
        """A run killed in its first step counts as an attempt."""
        RunProgressObserver(recording_progress, empty_progress).on_event(
            LifecycleEvent.start(scope=Scope.PIPELINE, name="OrdersPipeline")
        )

        assert recording_progress.saved == [empty_progress]

    @pytest.mark.parametrize(
        "event",
        [
            pytest.param(LifecycleEvent.start(scope=Scope.STEP, name="Orders"), id="step-starts"),
            pytest.param(
                LifecycleEvent.end(
                    scope=Scope.PROCESS,
                    name="Ledger",
                    duration_ms=1.0,
                    status=LifecycleStatus.SUCCESS,
                ),
                id="process-ends",
            ),
        ],
    )
    def test_other_events_are_not_saved(
        self,
        recording_progress: RecordingProgressStore,
        empty_progress: RunProgress,
        event: LifecycleEvent,
    ) -> None:
        RunProgressObserver(recording_progress, empty_progress).on_event(event)

        assert recording_progress.saved == []

    def test_steps_that_finish_together_are_all_saved_one_at_a_time(
        self, recording_progress: RecordingProgressStore, empty_progress: RunProgress
    ) -> None:
        """A step of a parallel process stays recorded, so a retry does not repeat it."""
        lock = _BusyLock()
        held: list[bool] = []
        recording_progress.before_save = lambda: held.append(lock.held)
        observer = RunProgressObserver(recording_progress, empty_progress, lock)
        first, second = (
            LifecycleEvent.end(
                scope=Scope.STEP, name=name, duration_ms=1.0, status=LifecycleStatus.SUCCESS
            )
            for name in ("Orders", "Published")
        )
        lock.ahead.append(lambda: observer.on_event(second))

        observer.on_event(first)

        assert held == [True, True]
        assert [saved.completed_steps for saved in recording_progress.saved] == [
            {"Published"},
            {"Published", "Orders"},
        ]
