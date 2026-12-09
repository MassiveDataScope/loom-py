"""Doubles shared by the FastAPI adapter unit tests."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, ClassVar, Protocol

from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.core.observability.event import LifecycleEvent
from loom.core.stores import NullStorePlugin, StoreWiring
from loom.core.stores.catalog import NO_CAPABILITIES, StoreCapabilities, StoreSpec
from loom.core.stores.profile import StorePluginContext
from loom.testing import LambdaTestClient

HEALTH_PATH = "/health"
"""Where every composed app answers its health probe."""


class RecordingLifecycleObserver:
    """Captures every lifecycle event emitted through the observability runtime."""

    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)


def route_paths(app: FastAPI) -> set[str]:
    """Read the path strings from a FastAPI app’s route table."""
    return {str(getattr(route, "path", "")) for route in app.routes}


class LabelledRecord(BaseModel):
    """A model no test scans, so a use case over it brings a model from outside the scan."""

    __tablename__ = "labelled_records_fixture"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField(length=50)


class ProbedBackend:
    """Store plugin delegating to ``none``, whose readiness the test sets on the class."""

    name: ClassVar[str] = "probed"
    repository_type: ClassVar[type[Any] | None] = None
    ready: ClassVar[bool | None] = None

    def capabilities(self, spec: StoreSpec) -> StoreCapabilities:
        del spec
        return NO_CAPABILITIES

    def build(
        self, ctx: ConfigContext, models: Sequence[type[BaseModel]], context: StorePluginContext
    ) -> StoreWiring:
        wiring = NullStorePlugin().build(ctx, models, context)
        readiness = None if self.ready is None else self._probe
        return StoreWiring(
            uow_factory=wiring.uow_factory,
            repo_registration_module=wiring.repo_registration_module,
            lifespan_init=wiring.lifespan_init,
            prepare_models=wiring.prepare_models,
            readiness=readiness,
        )

    async def _probe(self) -> bool:
        return bool(self.ready)


class Clock(Protocol):
    """Port a fixture use case injects; bound only by a caller module."""

    def now(self) -> str: ...


class FixedClock:
    """Implementation bound to :class:`Clock` by the modules under test."""

    def now(self) -> str:
        return "2026-01-01T00:00:00Z"


class ServeSource(Protocol):
    """A client of an app serving *source*, composed for the runtime under test."""

    def __call__(self, source: str) -> TestClient | LambdaTestClient: ...


class GetHealth(Protocol):
    """The status code and JSON body *app* answers ``GET`` :data:`HEALTH_PATH` with.

    The probe runs inside the app lifespan.
    """

    def __call__(self, app: FastAPI) -> tuple[int, Any]: ...
