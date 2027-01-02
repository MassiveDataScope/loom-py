"""No-op lifecycle observer for tests and disabled observability."""

from __future__ import annotations

from loom.core.observability.event import LifecycleEvent, Scope


class NoopObserver:
    """Lifecycle observer that discards every event.

    Used as the fallback when no backends are enabled and as the default
    observer in test fixtures that do not need observability assertions.
    """

    def listens_to(self, scope: Scope) -> bool:
        """Listen to no scope.

        Args:
            scope: Scope of the span about to open — ignored.
        """
        return False

    def on_event(self, event: LifecycleEvent) -> None:
        """Discard the event.

        Args:
            event: Lifecycle event — ignored.
        """

    def emit(self, event: LifecycleEvent) -> None:
        """Discard the event via the runtime-facing method."""
        self.on_event(event)


__all__ = ["NoopObserver"]
