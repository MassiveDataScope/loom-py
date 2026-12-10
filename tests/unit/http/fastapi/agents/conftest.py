"""Fixtures of the HTTP agent surface's unit tests."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from loom.ai.abc import FinalEvent, StateShape, TextDeltaEvent
from loom.core.identity import Identity
from loom.http.fastapi.agents.streaming import stream_sse
from loom.testing import make
from tests.helpers.agents import PYDANTIC_STATE_SHAPE, SCHEMA_STATE_SHAPE
from tests.helpers.ai import DEFAULT_USAGE, ScriptedEngine
from tests.unit.http.fastapi.agents.doubles import MidStreamCancel


@pytest.fixture
def identity() -> Identity:
    """The caller a stream runs for; nothing here reads who it is."""
    return make(Identity)


@pytest.fixture
def hanging_engine() -> ScriptedEngine:
    """An engine emitting one delta, then stalling half a second before its ``final``."""
    return ScriptedEngine(
        script=(
            TextDeltaEvent(text="first"),
            FinalEvent(output={"answer": "42"}, usage=DEFAULT_USAGE),
        ),
        delays_ms=(0, 500),
    )


@pytest.fixture
def cancel_mid_stream(identity: Identity) -> MidStreamCancel:
    """Cancel the consumer of a relayed run once its first frame arrived."""

    async def consume(engine: ScriptedEngine, seen: asyncio.Event) -> None:
        async with engine.run_stream("prompt", identity=identity) as events:
            async for _frame in stream_sse(events, heartbeat_ms=1000):
                seen.set()

    async def cancel(engine: ScriptedEngine) -> set[asyncio.Task[Any]]:
        before = asyncio.all_tasks()
        seen = asyncio.Event()
        consumer = asyncio.create_task(consume(engine, seen))
        await seen.wait()
        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer
        await asyncio.sleep(0)
        return asyncio.all_tasks() - before - {asyncio.current_task()}

    return cancel


@pytest.fixture(params=[SCHEMA_STATE_SHAPE, PYDANTIC_STATE_SHAPE], ids=["msgspec", "pydantic"])
def schema_shape(request: pytest.FixtureRequest) -> StateShape:
    """A declared state shape with a required ``brand`` and a defaulted ``km``, per library."""
    shape: StateShape = request.param
    return shape
