"""Lineage observer that persists ETL lifecycle events."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from loom.core.observability.protocol import LifecycleObserver
from loom.etl.lineage._records import (
    EventName,
    LineageRecord,
    PipelineRunRecord,
    ProcessRunRecord,
    RunStatus,
    StepRunRecord,
)
from loom.etl.lineage.sinks._protocol import LineageStore


class LineageObserver(LifecycleObserver):
    """Persist pipeline, process, and step lineage into an execution store."""

    def __init__(self, store: LineageStore) -> None:
        self._store = store
        self._lock = threading.Lock()
        self._open: dict[tuple[Scope, str], _OpenSpan] = {}

    def on_event(self, event: LifecycleEvent) -> None:
        """Persist ETL lifecycle events as lineage records."""
        if event.scope not in (Scope.PIPELINE, Scope.PROCESS, Scope.STEP):
            return
        key = (event.scope, event.id or event.name)
        if event.kind is EventKind.START:
            with self._lock:
                self._open[key] = _OpenSpan(event, started_at=datetime.now(tz=UTC))
        elif event.kind in (EventKind.END, EventKind.ERROR):
            with self._lock:
                span = self._open.pop(key, None)
            if span is not None:
                self._store.write_record(span.closed_by(event))


@dataclass(frozen=True, slots=True)
class _OpenSpan:
    """A pipeline, process or step that started and has not ended."""

    start: LifecycleEvent
    started_at: datetime

    def closed_by(self, end: LifecycleEvent) -> LineageRecord:
        """The record of the run that *end* completes."""
        attempt = self.start.meta.get("attempt")
        entity_id = self.start.id or self.start.name
        common: dict[str, Any] = {
            "run_id": self._text("run_id") or entity_id,
            "attempt_id": self._text("attempt_id") or entity_id,
            "attempt": attempt if isinstance(attempt, int) else 1,
            "run_key": self._text("run_key"),
            "started_at": self.started_at,
            "status": RunStatus.FAILED if end.kind is EventKind.ERROR else RunStatus.SUCCESS,
            "duration_ms": int(end.duration_ms or 0),
            "error_type": end.failure.type if end.failure else None,
            "error_code": end.failure.code if end.failure else None,
        }
        if self.start.scope is Scope.PIPELINE:
            return PipelineRunRecord(
                event=EventName.PIPELINE_END, pipeline=self.start.name, **common
            )
        if self.start.scope is Scope.PROCESS:
            return ProcessRunRecord(
                event=EventName.PROCESS_END,
                process_run_id=entity_id,
                process=self.start.name,
                **common,
            )
        return StepRunRecord(
            event=EventName.STEP_END,
            step_run_id=entity_id,
            step=self.start.name,
            process_run_id=self._text("process_run_id"),
            **common,
        )

    def _text(self, key: str) -> str | None:
        """The text that the span carries under *key*, or ``None`` when it is not text."""
        value = self.start.meta.get(key)
        return value if isinstance(value, str) else None


__all__ = ["LineageObserver"]
