"""Doubles shared by the REST unit tests."""

from __future__ import annotations

from typing import Any, Protocol

from fastapi import FastAPI

from loom.core.observability.event import LifecycleEvent
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import CompiledRoute


class CreateUserUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class ListUsersUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class CompileRoute(Protocol):
    """Compile a one-route REST interface for a use case."""

    def __call__(
        self, use_case: type[UseCase[Any, Any]], *, sortable: tuple[str, ...] | None = None
    ) -> CompiledRoute: ...


class RecordingLifecycleObserver:
    """Captures every lifecycle event emitted through the observability runtime."""

    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)


def route_paths(app: FastAPI) -> set[str]:
    return {str(getattr(route, "path", "")) for route in app.routes}
