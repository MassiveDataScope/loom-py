"""Fixtures of the HTTP agent surface's unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from loom.ai.abc import AgentEvent
from loom.core.identity import Identity
from loom.http.fastapi.agents.streaming import stream_sse
from loom.testing import make
from tests.helpers.sse import SseFrames


@pytest.fixture
def identity() -> Identity:
    """The caller a stream runs for; nothing here reads who it is."""
    return make(Identity)


@pytest.fixture
def sse_frames() -> SseFrames:
    """Encode an agent event stream as SSE and collect every frame it sends."""

    async def collect(
        events: AsyncIterator[AgentEvent], *, heartbeat_ms: int = 1000
    ) -> list[bytes]:
        return [frame async for frame in stream_sse(events, heartbeat_ms=heartbeat_ms)]

    return collect
