"""Fixtures shared by the host unit tests."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace

import msgspec
import pytest

from loom.ai.compiler import CompiledOutputHook
from loom.ai.declarative import PolicySpec
from loom.ai.execution._turn import TurnCallbacks
from loom.core.command import Command
from loom.core.identity import Identity
from tests.helpers.ai import StubDepsFactory
from tests.unit.ai.execution.doubles import GatedInvoker, incident_triage_plan

GATED_TOOL_TIMEOUT_MS = 200


@pytest.fixture
def deps() -> StubDepsFactory:
    """Per-invocation dependency factory carrying only the caller identity."""
    return StubDepsFactory()


@pytest.fixture
def turn() -> TurnCallbacks:
    """One admitted run of a verified caller continuing a conversation."""
    return TurnCallbacks(
        plan=incident_triage_plan(),
        identity=Identity(subject="user-1", roles=("analyst",), mechanism="test"),
        interaction_id="int-1",
        conversation_id="c-42",
        invoker=None,
    )


@pytest.fixture
def gated_invoker() -> GatedInvoker:
    """Invoker whose calls wait until the test opens the gate."""
    return GatedInvoker()


@pytest.fixture
def abandoned_hook(
    turn: TurnCallbacks, gated_invoker: GatedInvoker
) -> Callable[[int], Awaitable[asyncio.Future[object]]]:
    """Start a bounded hook call and cancel its consumer *times* times while the hook runs."""
    plan = msgspec.structs.replace(
        turn.plan, policies=PolicySpec(tool_timeout_ms=GATED_TOOL_TIMEOUT_MS)
    )
    gated = replace(turn, plan=plan, invoker=gated_invoker)
    hook = CompiledOutputHook(usecase="record", use_case=Command, accepted=frozenset())

    async def abandon(times: int) -> asyncio.Future[object]:
        consumer = asyncio.ensure_future(gated.bounded(hook, {}))
        await gated_invoker.entered.wait()
        for _ in range(times):
            consumer.cancel()
            await asyncio.sleep(0)
        return consumer

    return abandon
