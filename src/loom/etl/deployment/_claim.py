"""The hold of one attempt on its run key."""

from __future__ import annotations

import logging
import threading
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Self

from loom.core.errors import LoomError
from loom.core.log_names import LogField
from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from loom.etl._run_attempt import RunAttempt
from loom.etl.deployment._progress import RunProgress
from loom.etl.deployment._store import RunProgressStore
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.lineage._records import RunStatus

_log = logging.getLogger(__name__)

_TAKE_TRIES = 3
_RENEWALS_PER_LEASE = 3


class RunKeyBusy(LoomError):
    """Another attempt holds the run key. No step has run.

    Attributes:
        run_key: The unit of work asked for.
        attempt: The attempt that holds it, or ``None`` when several launches took
            the key at once and which one kept it is not known.
        deadline: Until when it holds the key if it does not renew it; a retry
            before then may be refused again. ``None`` when *attempt* is.
    """

    def __init__(
        self, run_key: str, attempt: RunAttempt | None = None, deadline: datetime | None = None
    ) -> None:
        super().__init__(run_key, attempt, deadline)
        self.run_key = run_key
        self.attempt = attempt
        self.deadline = deadline

    def __str__(self) -> str:
        if self.attempt is None or self.deadline is None:
            return f"run key {self.run_key!r} is being taken by other launches"
        return (
            f"run key {self.run_key!r} is held by attempt {self.attempt.number} of run "
            f"{self.attempt.run_id} until {self.deadline.isoformat()}, or later if it is still "
            "running"
        )


class RunKeyTakenOver(LoomError):
    """An attempt lost its run key while it ran, so it cannot say that the run is done.

    Attributes:
        run_key: The unit of work.
        attempt: The attempt that lost it.
    """

    def __init__(self, run_key: str, attempt: RunAttempt) -> None:
        super().__init__(run_key, attempt)
        self.run_key = run_key
        self.attempt = attempt

    def __str__(self) -> str:
        return (
            f"attempt {self.attempt.number} of run {self.attempt.run_id} lost the run key "
            f"{self.run_key!r} while it ran"
        )


class RunClaim:
    """The hold one attempt has on its run key, from :meth:`take` to the end of its ``with``.

    Inside the ``with`` a thread renews the hold, and as a ``LifecycleObserver`` the
    claim saves each step that ends. A save that fails is logged and the next one
    carries what it had. An attempt that finds its key taken stops saving, logs it
    and ends with :class:`RunKeyTakenOver`; the steps it was running are not stopped.

    Example::

        with RunClaim.take(store, "orders-2024-01-01", lease=timedelta(seconds=60)) as claim:
            run_steps(attempt=claim.attempt, skip=claim.completed_steps, observers=[claim])
            claim.complete()
    """

    def __init__(
        self,
        store: RunProgressStore,
        claimed: RunProgress,
        *,
        earlier: RunProgress | None,
        lease: timedelta,
    ) -> None:
        self._store = store
        self._progress = claimed
        self._attempt = claimed.attempt
        self._earlier = earlier
        self._lease = lease
        self._taken_over = False
        self._lock = threading.Lock()
        self._ended = threading.Event()
        self._renewal = threading.Thread(
            target=self._keep_renewing, name="loom-run-claim", daemon=True
        )

    @classmethod
    def take(
        cls,
        store: RunProgressStore,
        run_key: str,
        *,
        lease: timedelta,
        launch: str | None = None,
        resume: bool = True,
    ) -> Self:
        """Take *run_key* for a new attempt.

        Args:
            store: Where the progress of the key is kept.
            run_key: The unit of work.
            lease: How long the key stays held when the attempt dies.
            launch: As in :meth:`RunProgress.claim`.
            resume: As in :meth:`RunProgress.claim`.

        Raises:
            RunKeyBusy: When another attempt holds it.
        """
        for _ in range(_TAKE_TRIES):
            stored = store.load(run_key)
            now = datetime.now(tz=UTC)
            if stored is not None and stored.is_held(now):
                raise RunKeyBusy(run_key, stored.attempt, stored.deadline)
            claimed = RunProgress.claim(
                stored, run_key, now=now, lease=lease, launch=launch, resume=resume
            )
            claim = cls(store, claimed, earlier=stored, lease=lease)
            if claim._swap():
                return claim
        raise RunKeyBusy(run_key)

    @property
    def attempt(self) -> RunAttempt:
        """The attempt that took the key or, once withdrawn, the last one before it."""
        return self._attempt

    @property
    def completed_steps(self) -> frozenset[str]:
        """Names of the steps that have succeeded in the run."""
        return self._progress.completed_steps

    def on_event(self, event: LifecycleEvent) -> None:
        """Save that a step ended, and renew the hold. Any other event is ignored."""
        if event.scope is not Scope.STEP or event.kind is EventKind.START:
            return
        ended = RunStatus.SUCCESS if event.kind is EventKind.END else RunStatus.FAILED
        with self._lock:
            self._progress = self._progress.with_step(
                event.name, ended, now=datetime.now(tz=UTC), lease=self._lease
            )
            self._save_or_log()

    def renew(self) -> None:
        """Hold the key for another lease from now."""
        with self._lock:
            self._progress = self._progress.with_deadline(datetime.now(tz=UTC), self._lease)
            self._save_or_log()

    def complete(self) -> None:
        """Record that no step of the run is left. It is saved when the ``with`` ends."""
        with self._lock:
            self._progress = self._progress.with_completion(datetime.now(tz=UTC))

    def withdraw(self) -> None:
        """Leave the progress as it was before this attempt, which had nothing to run.

        The attempt is not counted. It is saved when the ``with`` ends. A run that this
        attempt opened stays.
        """
        if self._earlier is None:
            return
        with self._lock:
            self._progress = self._progress.without_attempt(self._earlier)
            self._attempt = self._earlier.attempt

    def __enter__(self) -> Self:
        self._renewal.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Let the key go.

        Raises:
            RunKeyTakenOver: When the attempt lost the key and no error is on its way out.
        """
        self._ended.set()
        self._renewal.join()
        with self._lock:
            self._progress = self._progress.with_release(datetime.now(tz=UTC))
            if exc is None:
                self._save()
            else:
                self._save_or_log()
        if self._taken_over and exc is None:
            raise RunKeyTakenOver(self._progress.run_key, self._attempt)

    def _keep_renewing(self) -> None:
        while not self._ended.wait(self._lease.total_seconds() / _RENEWALS_PER_LEASE):
            self.renew()

    def _save_or_log(self) -> None:
        try:
            self._save()
        except Exception:  # noqa: BLE001
            _log.warning(
                EtlEvent.RUN_PROGRESS_SAVE_FAILED,
                extra={EtlKey.RUN_KEY: self._progress.run_key},
                exc_info=True,
            )

    def _save(self) -> None:
        if self._taken_over or self._swap():
            return
        self._taken_over = True
        _log.error(
            EtlEvent.RUN_KEY_TAKEN_OVER,
            extra={
                EtlKey.RUN_KEY: self._progress.run_key,
                EtlKey.RUN_ID: self._attempt.run_id,
                LogField.ATTEMPT: self._attempt.number,
            },
        )

    def _swap(self) -> bool:
        """Store the progress, and say whether the key is still of this attempt.

        A write may take effect and its answer get lost. The store then refuses the
        next one, yet the stored copy is still of this attempt.
        """
        saved = self._store.save(self._progress)
        if saved is None:
            stored = self._store.load(self._progress.run_key)
            if stored is None or stored.attempt_id != self._progress.attempt_id:
                return False
            saved = self._store.save(self._progress.with_revision(stored.revision))
        if saved is None:
            return False
        self._progress = saved
        return True


__all__ = ["RunClaim", "RunKeyBusy", "RunKeyTakenOver"]
