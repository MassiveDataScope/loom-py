"""The one lifecycle observer the tests read emitted spans from.

Span structure answers "what shape is the trace"; lifecycle events answer
"was a START matched by an END" and "who acted when it started". The recorder
keeps each event with the subject acting when it arrived, so a test asks it
rather than filtering the raw list.
"""

from __future__ import annotations

from loom.core.identity import IdentityContext
from loom.core.observability.event import EventKind, LifecycleEvent, Scope


class EventCollector:
    """Lifecycle observer that keeps every event it receives, with who acted then.

    ``list.append`` is atomic, which is all the thread safety a collector needs
    under the multi-worker runtime.
    """

    def __init__(self) -> None:
        self._acted: list[tuple[LifecycleEvent, str]] = []

    def on_event(self, event: LifecycleEvent) -> None:
        """Record one lifecycle event with the subject acting when it was emitted."""
        self._acted.append((event, IdentityContext.current().effective.subject))

    @property
    def events(self) -> list[LifecycleEvent]:
        """Every event received, in arrival order."""
        return [event for event, _ in self._acted]

    def scoped(self, scope: Scope) -> list[LifecycleEvent]:
        """Every event of one scope, in arrival order."""
        return [event for event in self.events if event.scope is scope]

    def kinds(self, scope: Scope) -> list[EventKind]:
        """The kind of every event of one scope, in arrival order."""
        return [event.kind for event in self.scoped(scope)]

    def of(self, scope: Scope, kind: EventKind) -> list[LifecycleEvent]:
        """Every event of one scope and one kind, in arrival order."""
        return [event for event in self.scoped(scope) if event.kind is kind]

    def closing(self, scope: Scope) -> LifecycleEvent:
        """The first event of one scope that closes a span, whatever its outcome.

        Raises:
            LookupError: When no span of that scope closed.
        """
        for event in self.scoped(scope):
            if event.kind is not EventKind.START:
                return event
        raise LookupError(f"no {scope} span closed")

    def acting_at_start(self, scope: Scope) -> list[str]:
        """The subject acting when each span of *scope* started, in order."""
        return [
            subject
            for event, subject in self._acted
            if event.scope is scope and event.kind is EventKind.START
        ]
