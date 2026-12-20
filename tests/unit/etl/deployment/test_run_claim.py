"""One attempt at a time holds a run key, and only that one writes its progress."""

from __future__ import annotations

import pickle
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest

from loom.core.log_names import LogField
from loom.core.observability.event import LifecycleEvent, LifecycleStatus, Scope
from loom.etl._run_attempt import RunAttempt
from loom.etl.deployment import RunKeyBusy, RunKeyTakenOver, RunProgress
from loom.etl.deployment._claim import RunClaim
from loom.etl.event import ETLEvent
from loom.testing import make
from tests.helpers.run_progress import InMemoryProgressStore

_KEY = "orders-2024-01-01"
_LEASE = timedelta(seconds=60)
_FAILED = LifecycleEvent.exception(
    scope=Scope.STEP, name="Publish", duration_ms=5.0, error=ValueError()
)
_EXTRACTED, _PUBLISHED, *_MORE = (
    LifecycleEvent.end(scope=Scope.STEP, name=name, duration_ms=1.0, status=LifecycleStatus.SUCCESS)
    for name in ("Extract", "Publish", "Clean", "Join", "Rank", "Count")
)
_OTHER = make(RunAttempt, run_id="run-1", number=2)


class TestTakingTheKey:
    def test_a_key_that_is_held_is_refused(self, progress_store: InMemoryProgressStore) -> None:
        holder = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)

        stored = progress_store.load(_KEY)
        with pytest.raises(RunKeyBusy) as refused:
            RunClaim.take(progress_store, _KEY, stored, lease=_LEASE)

        assert refused.value.attempt == holder.attempt
        assert refused.value.deadline == progress_store.stored[_KEY].deadline

    def test_of_two_attempts_that_read_the_same_copy_only_one_takes_it(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        winners: list[RunClaim] = []

        def overtake() -> None:
            progress_store.before_save = lambda: None
            winners.append(
                RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
            )

        progress_store.before_save = overtake

        stored = progress_store.load(_KEY)
        with pytest.raises(RunKeyBusy) as refused:
            RunClaim.take(progress_store, _KEY, stored, lease=_LEASE)

        assert refused.value.attempt == winners[0].attempt

    def test_the_key_of_a_dead_attempt_goes_to_the_next_one(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        dead = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.stored[_KEY] = progress_store.stored[_KEY].with_deadline(
            datetime(2024, 1, 1, tzinfo=UTC), _LEASE
        )

        following = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)

        assert following.attempt.run_id == dead.attempt.run_id
        assert following.attempt.number == 2

    def test_a_key_that_another_launch_took_and_let_go_is_refused(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        def overtake() -> None:
            progress_store.stored[_KEY] = make(
                RunProgress, run_key=_KEY, deadline=None, revision=f"other-{time.monotonic_ns()}"
            )

        progress_store.before_save = overtake

        stored = progress_store.load(_KEY)
        with pytest.raises(RunKeyBusy, match="another launch was taking it") as refused:
            RunClaim.take(progress_store, _KEY, stored, lease=_LEASE)

        assert refused.value.attempt is None
        assert progress_store.saved == []

    def test_a_key_the_store_gave_too_late_to_renew_is_refused(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        progress_store.after_save = lambda: time.sleep(0.15)

        with pytest.raises(RunKeyBusy, match="too long to answer"):
            RunClaim.take(progress_store, _KEY, None, lease=timedelta(milliseconds=300))


class TestHoldingTheKey:
    def test_the_key_is_renewed_while_nothing_else_happens(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        renewed = threading.Event()
        claim = RunClaim.take(
            progress_store, _KEY, progress_store.load(_KEY), lease=timedelta(milliseconds=300)
        )
        taken = progress_store.stored[_KEY]
        progress_store.after_save = renewed.set

        with claim:
            assert renewed.wait(timeout=10)
            held = progress_store.stored[_KEY]

        assert held.deadline is not None
        assert taken.deadline is not None
        assert held.deadline > taken.deadline
        assert held.attempt == claim.attempt

    def test_steps_that_end_together_are_all_saved(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.before_save = lambda: time.sleep(0.002)

        with claim, ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(claim.on_event, [_EXTRACTED, _PUBLISHED, *_MORE]))

        assert progress_store.stored[_KEY].completed_steps == {
            "Extract",
            "Publish",
            "Clean",
            "Join",
            "Rank",
            "Count",
        }

    @pytest.mark.parametrize(
        "event",
        [
            pytest.param(LifecycleEvent.start(scope=Scope.STEP, name="Publish"), id="step-starts"),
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
        self, progress_store: InMemoryProgressStore, event: LifecycleEvent
    ) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)

        claim.on_event(event)

        assert len(progress_store.saved) == 1

    def test_a_step_that_ends_renews_the_key(self, progress_store: InMemoryProgressStore) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        taken = progress_store.stored[_KEY].deadline

        claim.on_event(_EXTRACTED)

        renewed = progress_store.stored[_KEY].deadline
        assert taken is not None
        assert renewed is not None
        assert renewed > taken

    def test_a_save_that_fails_is_logged_and_the_next_one_carries_its_step(
        self, progress_store: InMemoryProgressStore, caplog: pytest.LogCaptureFixture
    ) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.fail_next_save(OSError("bucket unavailable"))

        claim.on_event(_EXTRACTED)
        claim.on_event(_FAILED)

        assert caplog.messages == [ETLEvent.RUN_PROGRESS_SAVE_FAILED]
        assert [(s.step, s.status) for s in progress_store.stored[_KEY].steps] == [
            ("Extract", "success"),
            ("Publish", "failed"),
        ]

    def test_a_save_whose_answer_is_lost_does_not_lose_the_key(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        with RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE) as claim:
            progress_store.fail_next_save(OSError("connection reset"), written=True)
            claim.on_event(_EXTRACTED)
            claim.on_event(_PUBLISHED)

        assert progress_store.stored[_KEY].completed_steps == {"Extract", "Publish"}


class TestLosingTheKey:
    def test_an_attempt_whose_key_was_taken_stops_saving_and_fails(
        self, progress_store: InMemoryProgressStore, caplog: pytest.LogCaptureFixture
    ) -> None:
        frozen = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.stored[_KEY] = progress_store.stored[_KEY].with_release(datetime.now(UTC))
        following = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)

        with pytest.raises(RunKeyTakenOver) as lost, frozen:
            frozen.on_event(_EXTRACTED)

        assert lost.value.attempt == frozen.attempt
        assert progress_store.stored[_KEY].attempt == following.attempt
        assert progress_store.stored[_KEY].steps == ()
        assert [(r.msg, getattr(r, LogField.ATTEMPT)) for r in caplog.records] == [
            (ETLEvent.RUN_KEY_TAKEN_OVER, 1)
        ]

    def test_an_attempt_whose_key_was_taken_cannot_complete_the_run(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        frozen = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.stored[_KEY] = make(
            RunProgress, run_key=_KEY, completed_at=None, revision="other"
        )

        with pytest.raises(RunKeyTakenOver):
            frozen.complete()

        assert progress_store.stored[_KEY].completed_at is None

    @pytest.mark.parametrize("written", [False, True], ids=["not-written", "answer-lost"])
    def test_a_completion_that_cannot_be_saved_leaves_the_run_open(
        self, progress_store: InMemoryProgressStore, written: bool
    ) -> None:
        claim = RunClaim.take(progress_store, _KEY, None, lease=_LEASE)
        progress_store.fail_next_save(OSError("bucket unavailable"), written=written)

        with pytest.raises(OSError, match="bucket unavailable"), claim:
            claim.complete()

        stored = progress_store.stored[_KEY]
        assert (stored.deadline, stored.completed_at) == (None, None)

    def test_the_error_of_a_step_is_not_hidden(self, progress_store: InMemoryProgressStore) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.stored[_KEY] = make(RunProgress, run_key=_KEY, revision="other")

        with pytest.raises(ConnectionError), claim:
            raise ConnectionError("model unavailable")


class TestLettingTheKeyGo:
    def test_an_attempt_that_fails_frees_the_key(
        self, progress_store: InMemoryProgressStore
    ) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)

        with pytest.raises(ConnectionError), claim:
            raise ConnectionError("model unavailable")

        stored = progress_store.stored[_KEY]
        assert (stored.deadline, stored.completed_at) == (None, None)

    @pytest.mark.parametrize(
        ("error", "raised"), [(None, OSError), (ConnectionError("model"), ConnectionError)]
    )
    def test_a_release_that_cannot_be_saved_fails_the_attempt_unless_it_failed_already(
        self,
        progress_store: InMemoryProgressStore,
        error: Exception | None,
        raised: type[Exception],
    ) -> None:
        claim = RunClaim.take(progress_store, _KEY, progress_store.load(_KEY), lease=_LEASE)
        progress_store.fail_next_save(OSError("bucket unavailable"))

        with pytest.raises(raised), claim:
            if error is not None:
                raise error


class TestErrors:
    @pytest.mark.parametrize(
        "error",
        [
            RunKeyBusy(_KEY, _OTHER, datetime(2024, 1, 1, tzinfo=UTC)),
            RunKeyTakenOver(_KEY, _OTHER),
        ],
        ids=["busy", "taken-over"],
    )
    def test_its_errors_reach_another_process_whole(
        self, error: RunKeyBusy | RunKeyTakenOver
    ) -> None:
        received = pickle.loads(pickle.dumps(error))

        assert (str(received), received.attempt) == (str(error), _OTHER)
