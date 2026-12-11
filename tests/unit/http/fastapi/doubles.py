"""Doubles shared by the FastAPI adapter unit tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar, Protocol

from anyio.lowlevel import checkpoint
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.types import Message

from loom.core.bootstrap import Kernel
from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.core.stores import NullStorePlugin, StoreWiring
from loom.core.stores.catalog import NO_CAPABILITIES, StoreCapabilities, StoreSpec
from loom.core.stores.profile import StorePluginContext
from loom.core.use_case.use_case import UseCase
from loom.http.auth.abc import Authenticator
from loom.testing import LambdaTestClient
from tests.helpers.asgi import AsgiRecorder, StreamingClient

HEALTH_PATH = "/health"
"""Where every composed app answers its health probe."""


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


class ServeConfig(Protocol):
    """A client of the app the configuration at *path* declares, for the runtime under test.

    *authenticator* is the mechanism of an ``auth: {custom: true}`` configuration.
    """

    def __call__(
        self, path: str, authenticator: Authenticator | None = ...
    ) -> TestClient | LambdaTestClient: ...


class GetHealth(Protocol):
    """The status code and JSON body *app* answers ``GET`` :data:`HEALTH_PATH` with.

    The probe runs inside the app lifespan.
    """

    def __call__(self, app: FastAPI) -> tuple[int, Any]: ...


class BuildKernel(Protocol):
    """A kernel that compiled *use_cases*, built as every application builds its core."""

    def __call__(self, *use_cases: type[UseCase[Any, Any]]) -> Kernel: ...


@dataclass(slots=True)
class HeldFrames:
    """Encoded frames sent in two halves, held apart until :attr:`release` is set.

    Attributes:
        release: Set to send the second half.
        yielded_by: The task that yielded a frame.
        closed_by: The task that completed the frames' cleanup.
    """

    before: tuple[bytes, ...]
    after: tuple[bytes, ...]
    release: asyncio.Event = field(default_factory=asyncio.Event)
    yielded_by: asyncio.Task[Any] | None = None
    closed_by: asyncio.Task[Any] | None = None

    def release_on_comment(self, chunk: bytes) -> None:
        """Resume the frames when the client receives an SSE comment."""
        if chunk.startswith(b":"):
            self.release.set()

    async def frames(self) -> AsyncGenerator[bytes]:
        """Yield *before*, wait for the release, then yield *after*."""
        try:
            for frame in self.before:
                self.yielded_by = asyncio.current_task()
                yield frame
            await self.release.wait()
            for frame in self.after:
                self.yielded_by = asyncio.current_task()
                yield frame
        finally:
            await checkpoint()
            self.closed_by = asyncio.current_task()


class StalledClient(AsgiRecorder):
    """A client whose connection stalls on the second body chunk.

    The response is cancelled while it waits on that send: its frames are left
    suspended at the frame being sent, as on a real socket that stopped draining.
    """

    def __init__(self) -> None:
        super().__init__(b"")
        self.stalled = asyncio.Event()
        self.leave = asyncio.Event()

    async def receive(self) -> dict[str, Any]:
        """Report the client gone when asked to leave."""
        await self.leave.wait()
        return {"type": "http.disconnect"}

    async def send(self, message: dict[str, Any]) -> None:
        """Keep *message*; stall forever on the second body chunk."""
        await super().send(message)
        if sum(sent["type"] == "http.response.body" for sent in self.sent) == 2:
            self.stalled.set()
            await asyncio.Event().wait()


class BrokenPipeClient(StreamingClient):
    """A client whose socket fails as soon as the server sends a body chunk."""

    async def send(self, message: Message) -> None:
        """Raise a broken pipe on the first body chunk."""
        if message["type"] == "http.response.body":
            raise BrokenPipeError
        await super().send(message)
