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
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.lineage._records import RunStatus

_log = logging.getLogger(__name__)

_RENEWALS_PER_LEASE = 3


class RunKeyBusy(LoomError):
    """Another attempt holds the run key. No step has run.

    Attributes:
        run_key: The unit of work asked for.
        attempt: The attempt that holds it, or ``None`` when the key could not be
            taken and no attempt is known to hold it.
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
            return (
                f"run key {self.run_key!r} could not be taken: another launch was taking it, or "
                "the progress store took too long to answer"
            )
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
    and ends with :class:`RunKeyTakenOver`: it starts no other step or write, and a
    write already under way is not stopped.

    Example::

        stored = store.load("orders-2024-01-01")
        lease = timedelta(seconds=60)
        with RunClaim.take(store, "orders-2024-01-01", stored, lease=lease) as claim:
            run_steps(attempt=claim.attempt, skip=claim.completed_steps, observers=[claim])
            claim.complete()
    """

    def __init__(
        self,
        store: RunProgressStore,
        claimed: RunProgress,
        *,
        lease: timedelta,
    ) -> None:
        self._store = store
        self._progress = claimed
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
        stored: RunProgress | None,
        *,
        lease: timedelta,
        launch: str | None = None,
        resume: bool = True,
    ) -> Self:
        """Take *run_key* for a new attempt.

        An error of the store is raised as it is. If its write took effect all the same,
        the key stays held until the lease ends.

        Args:
            store: Where the progress of the key is kept.
            run_key: The unit of work.
            stored: What *store* has for the key, as the caller read it. The key is
                taken only if that has not changed since.
            lease: How long the key stays held when the attempt dies.
            launch: The launcher's name for this execution.
            resume: Whether a run with steps left is continued.

        Raises:
            RunKeyBusy: When another attempt holds the key or took it first, or when the
                store answered too late for the first renewal to be in time.
        """
        now = datetime.now(tz=UTC)
        if stored is not None and stored.is_held(now):
            raise RunKeyBusy(run_key, stored.attempt, stored.deadline)
        claimed = RunProgress.claim(
            stored, run_key, now=now, lease=lease, launch=launch, resume=resume
        )
        claim = cls(store, claimed, lease=lease)
        if not claim._swap(claimed):
            holder = store.load(run_key)
            if holder is None or not holder.is_held(datetime.now(tz=UTC)):
                raise RunKeyBusy(run_key)
            raise RunKeyBusy(run_key, holder.attempt, holder.deadline)
        if datetime.now(tz=UTC) - now > lease / _RENEWALS_PER_LEASE:
            raise RunKeyBusy(run_key)
        return claim

    @property
    def attempt(self) -> RunAttempt:
        """The attempt that took the key."""
        return self._progress.attempt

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
            now = datetime.now(tz=UTC)
            self._progress = self._progress.with_step(event.name, ended, now=now).with_deadline(
                now, self._lease
            )
            self._save_or_log()

    def check_run_key(self) -> None:
        """Renew the hold, to know that the key is still of this attempt.

        A store that cannot answer does not stop the attempt: the failure is logged.

        Raises:
            RunKeyTakenOver: When the attempt lost the key.
        """
        with self._lock:
            self._progress = self._progress.with_deadline(datetime.now(tz=UTC), self._lease)
            self._save_or_log()
        self._refuse_if_taken_over()

    def complete(self) -> None:
        """Save that no step of the run is left. The key is still held.

        When that cannot be saved the run stays open, for the next launch to complete.

        Raises:
            RunKeyTakenOver: When the attempt lost the key.
        """
        with self._lock:
            self._save(self._progress.with_completion(datetime.now(tz=UTC)))
        self._refuse_if_taken_over()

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
                self._save(self._progress)
            else:
                self._save_or_log()
        if exc is None:
            self._refuse_if_taken_over()

    def _refuse_if_taken_over(self) -> None:
        if self._taken_over:
            raise RunKeyTakenOver(self._progress.run_key, self.attempt)

    def _keep_renewing(self) -> None:
        while not self._ended.wait(self._lease.total_seconds() / _RENEWALS_PER_LEASE):
            with self._lock:
                self._progress = self._progress.with_deadline(datetime.now(tz=UTC), self._lease)
                self._save_or_log()

    def _save_or_log(self) -> None:
        try:
            self._save(self._progress)
        except Exception:  # noqa: BLE001
            _log.warning(
                ETLEvent.RUN_PROGRESS_SAVE_FAILED,
                extra={ETLKey.RUN_KEY: self._progress.run_key},
                exc_info=True,
            )

    def _save(self, progress: RunProgress) -> None:
        if self._taken_over or self._swap(progress):
            return
        self._taken_over = True
        _log.error(
            ETLEvent.RUN_KEY_TAKEN_OVER,
            extra={
                ETLKey.RUN_KEY: self._progress.run_key,
                ETLKey.RUN_ID: self.attempt.run_id,
                LogField.ATTEMPT: self.attempt.number,
            },
        )

    def _swap(self, progress: RunProgress) -> bool:
        """Store *progress*, and say whether the key is still of this attempt.

        A write may take effect and its answer get lost. The store then refuses the
        next one, yet the stored copy is still of this attempt.
        """
        saved = self._store.save(progress)
        if saved is None:
            stored = self._store.load(progress.run_key)
            if stored is None or stored.attempt_id != progress.attempt_id:
                return False
            saved = self._store.save(progress.with_revision(stored.revision))
        if saved is None:
            return False
        self._progress = saved
        return True


__all__ = ["RunClaim", "RunKeyBusy", "RunKeyTakenOver"]
