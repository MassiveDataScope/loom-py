"""Lifecycle observer that writes every event as a log record."""

from __future__ import annotations

import logging
from typing import Final

from loom.core.log_names import LogField, LogKey, ValueKind
from loom.core.observability.diagnostic import ObservabilityEvent
from loom.core.observability.event import EventKind, LifecycleEvent, Scope

_log = logging.getLogger(__name__)


class LifecycleKey(LogKey):
    """The fields a lifecycle record writes beside the shared ones."""

    EVENT_ID = "loom.lifecycle.event_id"
    META = "loom.lifecycle.meta", ValueKind.OBJECT


_EVENTS: Final = {
    EventKind.START: ObservabilityEvent.LIFECYCLE_STARTED,
    EventKind.END: ObservabilityEvent.LIFECYCLE_ENDED,
    EventKind.ERROR: ObservabilityEvent.LIFECYCLE_FAILED,
}


class LogLifecycleObserver:
    """Lifecycle observer that emits every event as a log record.

    Levels by scope and kind:
    - ``TRANSPORT`` (produce/consume/encode/decode): ``debug`` for END, ``warning`` for ERROR.
      Transport events are high-frequency and must not pollute INFO logs.
    - ``START``: ``debug``, except a ``PIPELINE`` start, which is ``info``.
    - ``END``: ``info`` — standard operational visibility — except ``NODE`` and
      ``TERMINAL``, which are ``debug``: one per message and step.
    - ``ERROR``: ``error`` — always visible.

    It does not configure logging; the process does, through
    ``observability.log``.
    """

    def listens_to(self, scope: Scope) -> bool:
        """Whether the logger writes the start or the end of a *scope* span now.

        Args:
            scope: Scope of the span about to open.
        """
        return _log.isEnabledFor(
            max(scope.log_level(EventKind.START), scope.log_level(EventKind.END))
        )

    def on_event(self, event: LifecycleEvent) -> None:
        """Write one lifecycle event as a log record.

        Args:
            event: Lifecycle event to log.
        """
        level = event.log_level
        if not _log.isEnabledFor(level):
            return
        fields: dict[str, object] = {
            LogField.SCOPE: event.scope.value,
            LogField.NAME: event.name,
            LogField.CORRELATION_ID: event.correlation_id,
        }
        if event.id is not None:
            fields[LifecycleKey.EVENT_ID] = event.id
        if event.kind is not EventKind.START:
            fields[LogField.DURATION_MS] = event.duration_ms
        if event.kind is EventKind.END and event.status is not None:
            fields[LogField.STATUS] = event.status.value
        if event.failure is not None:
            fields |= event.failure.fields()
        if event.trace_id is not None:
            fields[LogField.TRACE_ID] = event.trace_id
        fields |= {LifecycleKey.META.of(key): value for key, value in event.meta.items()}
        _log.log(level, _EVENTS[event.kind], extra=fields)


__all__ = ["LogLifecycleObserver"]
