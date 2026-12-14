"""Doubles shared by the agent-run execution tests."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Protocol

from loom.ai.abc import AgentEngine, AgentEvent
from loom.ai.execution import AgentHost
from loom.core.execution import ExecutionScope, current_execution, execution_identity
from loom.core.identity import Identity
from loom.testing import make
from tests.helpers.agents import scripted_plan
from tests.helpers.ai import ScriptedEngine

AGENT = "acme-analyst"
SERVER = "acme-crm"
TOOL = "find_orders"

ALICE = make(Identity, subject="acme-alice", roles=("analyst",), mechanism="test")
BOB = make(Identity, subject="acme-bob", roles=("analyst",), mechanism="test")

PLANS = (scripted_plan(AGENT),)
"""The plans every host of this folder runs: the one agent."""


class MakeRuntime(Protocol):
    """Builds a host, not entered, serving one engine as the one agent."""

    def __call__(self, engine: AgentEngine) -> AgentHost:
        """Return the host running :data:`PLANS` with *engine*."""
        ...


class AcmeActingEngine(ScriptedEngine):
    """A scripted engine recording who acts while each event is produced.

    Args:
        during: Awaited before each event, inside the run, when given.
        script: Events to replay, terminal event last.
        delays_ms: Delay before each event.
    """

    def __init__(
        self,
        *,
        during: Callable[[], Awaitable[object]] | None = None,
        script: Sequence[AgentEvent] | None = None,
        delays_ms: Sequence[int] = (),
    ) -> None:
        super().__init__(script=script, delays_ms=delays_ms)
        self.during = during
        self.acting: list[Identity] = []
        self.in_execution: list[bool] = []

    async def _iterate(self) -> AsyncGenerator[AgentEvent, None]:
        async for event in super()._iterate():
            self.acting.append(execution_identity())
            self.in_execution.append(current_execution() is not None)
            if self.during is not None:
                await self.during()
            yield event


@dataclass(frozen=True, slots=True)
class AcmeNativeAccess:
    """What the native engine double hands back: its guard."""

    guard: Callable[[], AbstractAsyncContextManager[None]]


class AcmeNativeEngine(ScriptedEngine):
    """The scripted engine, also publishing ``native()``."""

    def native(
        self,
        *,
        identity: Identity,
        state: object | None = None,
        guard: Callable[[], AbstractAsyncContextManager[None]],
    ) -> AcmeNativeAccess:
        del identity, state
        return AcmeNativeAccess(guard=guard)


@asynccontextmanager
async def alice_guard() -> AsyncIterator[None]:
    """The guard the host hands over: the run's body is an execution acting as Alice."""
    with ExecutionScope(ALICE):
        yield
