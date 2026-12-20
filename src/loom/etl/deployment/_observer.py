"""Saves the progress of a run as it starts and as its steps end."""

from __future__ import annotations

import logging
import threading
from contextlib import AbstractContextManager
from typing import Any

from loom.core.log_names import LogField
from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from loom.etl.deployment._progress import RunProgress
from loom.etl.deployment._store import RunProgressStore
from loom.etl.event import EtlEvent
from loom.etl.lineage._records import RunStatus

_log = logging.getLogger(__name__)


class RunProgressObserver:
    """``LifecycleObserver`` that saves the progress when the run starts and after each step ends.

    A run that fails leaves its progress behind, and the next attempt skips the
    steps that succeeded. Steps of parallel processes report from several
    threads, so each change is saved before the next one starts. A save that
    fails is logged and does not stop the run.

    Args:
        store: Where the progress is saved.
        initial: The progress before the first step of this attempt.
        lock: Held while one change is applied and saved. A new lock by default.
    """

    def __init__(
        self,
        store: RunProgressStore,
        initial: RunProgress,
        lock: AbstractContextManager[Any] | None = None,
    ) -> None:
        self._store = store
        self._progress = initial
        self._lock = lock or threading.Lock()

    def on_event(self, event: LifecycleEvent) -> None:
        """Record that the attempt started, or that a step ended. Any other event is ignored."""
        if event.scope is Scope.PIPELINE and event.kind is EventKind.START:
            with self._lock:
                self._save(event, event.kind)
        elif event.scope is Scope.STEP and event.kind is not EventKind.START:
            ended = RunStatus.SUCCESS if event.kind is EventKind.END else RunStatus.FAILED
            with self._lock:
                self._progress = self._progress.with_step(event.name, ended)
                self._save(event, ended)

    def _save(self, event: LifecycleEvent, status: str) -> None:
        try:
            self._store.save(self._progress)
        except Exception:  # noqa: BLE001
            _log.warning(
                EtlEvent.RUN_PROGRESS_SAVE_FAILED,
                extra={LogField.NAME: event.name, LogField.STATUS: status},
                exc_info=True,
            )


__all__ = ["RunProgressObserver"]
