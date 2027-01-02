"""Structural contracts of observability."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from loom.core.observability.event import LifecycleEvent, Scope


class LifecycleObserver(Protocol):
    """Observer that receives lifecycle events from an ``Observability``.

    Implementors must be safe to call from any thread. Raising inside
    ``on_event`` is allowed — ``Observability.emit`` isolates failures
    per-observer so one broken observer never interrupts the others.

    Example::

        class MyObserver:
            def on_event(self, event: LifecycleEvent) -> None:
                if event.kind is EventKind.ERROR:
                    alert(event.failure)
    """

    def on_event(self, event: LifecycleEvent) -> None:
        """Handle one lifecycle event.

        Args:
            event: Immutable lifecycle event from the runtime.
        """
        ...


@runtime_checkable
class SelectiveObserver(Protocol):
    """Observer that says which successful spans it has no use for.

    Optional: a ``LifecycleObserver`` without ``listens_to`` receives every
    event. When no observer listens to a scope and no tracer records, the
    ``START`` and ``END`` events of its spans are not built. ``ERROR`` events
    reach every observer whatever ``listens_to`` says.

    ``listens_to`` is asked for each span, so it must be cheap.

    Example::

        class SlowJobObserver:
            def listens_to(self, scope: Scope) -> bool:
                return scope is Scope.JOB

            def on_event(self, event: LifecycleEvent) -> None:
                record(event)
    """

    def listens_to(self, scope: Scope) -> bool:
        """Whether this observer does anything with a successful span of *scope*.

        Args:
            scope: Scope of the span about to open.
        """
        ...


class SpanFlusher(Protocol):
    """Span exporter pipeline the runtime may drain on demand.

    Implemented by ``opentelemetry.sdk.trace.TracerProvider``. Declaring it
    structurally keeps the SDK — an extras-only dependency — out of the
    runtime's imports.

    Example::

        provider.add_span_processor(BatchSpanProcessor(exporter))
        flusher: SpanFlusher = provider
    """

    def force_flush(self) -> bool:
        """Export every span already ended.

        Returns:
            ``True`` when the pipeline drained before its own timeout.
        """
        ...


__all__ = ["LifecycleObserver", "SelectiveObserver", "SpanFlusher"]
