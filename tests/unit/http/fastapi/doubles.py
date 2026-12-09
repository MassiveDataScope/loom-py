"""Doubles shared by the FastAPI adapter unit tests."""

from __future__ import annotations

from fastapi import FastAPI

from loom.core.observability.event import LifecycleEvent


class RecordingLifecycleObserver:
    """Captures every lifecycle event emitted through the observability runtime."""

    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)


def route_paths(app: FastAPI) -> set[str]:
    """Read the path strings from a FastAPI app’s route table."""
    return {str(getattr(route, "path", "")) for route in app.routes}
