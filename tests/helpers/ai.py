"""Shared offline AI runtime doubles and configuration builders for tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, ClassVar

import anyio

from loom.ai.abc import (
    AgentEngine,
    AgentEvent,
    AgentResult,
    AgentUsage,
    Conversation,
    FinalEvent,
    HealthState,
    HealthStatus,
    Prompt,
    TextDeltaEvent,
)
from loom.ai.config import A2AAgentConfig, A2AConfig, AgentEndpointConfig, AiConfig, McpServerConfig
from loom.ai.engines.pydantic_ai import create_a2a_client, create_mcp_client
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.ai.execution import A2AClientFactory, McpClientFactory
from loom.ai.inference import InferenceTarget
from loom.composition._ai import MarkerDeclarations
from loom.core.di import LoomContainer
from loom.core.di.graph import ClassNode
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.identity import Identity
from loom.core.use_case.registry import UseCaseRegistry

DEFAULT_USAGE = AgentUsage(
    input_tokens=11,
    output_tokens=7,
    requests=1,
    duration_ms=3,
    cache_read_tokens=4,
    cache_write_tokens=2,
    tool_calls=1,
    cost=Decimal("0.0021"),
    details={"reasoning_tokens": 5},
)
"""Fixed usage every scripted terminal event carries.

Every counter is distinct and non-zero, including one that only exists in
``details``, so a surface that drops or confuses one of them fails a test
rather than passing on a shared default of ``0``.
"""

DEFAULT_OUTPUT: Mapping[str, Any] = {"answer": "42"}
"""Fixed decoded output the default script returns."""


def default_script(output: object = DEFAULT_OUTPUT) -> tuple[AgentEvent, ...]:
    """Return the canonical success script: one delta plus one ``final``."""
    return (TextDeltaEvent(text="ok"), FinalEvent(output=output, usage=DEFAULT_USAGE))


@dataclass(frozen=True, slots=True)
class EventReplay:
    """An agent event stream replaying *events*, then raising *failure* when one is given.

    Args:
        events: Events to replay, in order.
        failure: Raised once every event was replayed; without one the stream
            simply ends.
    """

    events: Sequence[AgentEvent]
    failure: Exception | None = None

    async def __aiter__(self) -> AsyncIterator[AgentEvent]:
        """Yield every event, then raise the failure."""
        for event in self.events:
            yield event
        if self.failure is not None:
            raise self.failure


class ScopedConsumer:
    """Await a run inside a scope that re-delivers cancellation."""

    def __init__(self) -> None:
        self.scope = anyio.CancelScope()

    async def consume(self, run: Awaitable[object]) -> None:
        """Await the run inside the consumer's scope."""
        with self.scope:
            await run


class StreamConsumer:
    """Leave a stream after one event, optionally with a body failure."""

    def __init__(self, stream: AbstractAsyncContextManager[AsyncIterator[AgentEvent]]) -> None:
        self._stream = stream

    async def read_first_event(self, failure: Exception | None = None) -> None:
        """Read one event and leave the stream context."""
        async with self._stream as events:
            await anext(events)
            if failure is not None:
                raise failure


class ScriptedEngine:
    """Offline :class:`~loom.ai.abc.AgentEngine` double with explicit delays.

    ``FakeAgentEngine`` replays a script instantly, which cannot express the
    timing the limit and cancellation tests need.  This double adds a declared
    per-event delay and counts the cancellations the stream observes.

    Args:
        script: Events to replay, terminal event last.
        delays_ms: Delay before each event, positionally aligned with
            ``script``; missing positions default to ``0``.
        unwind_ms: Time the iterator takes to unwind.
        health_status: Status reported by :meth:`health`.
        health_gate: When set, :meth:`health` waits on it before answering, so
            a test can hold the background probe open indefinitely.
        close_gate: When set, the stream waits for it even after cancellation.
        holds_scope: Keep an anyio task group open across iteration.
        failure: Exception raised after the last scripted event.
        close_failure: Exception raised after closing the stream.
        event_after_cancel: Event yielded instead of re-raising a cancellation,
            as an engine that swallows it would.
        health_failures: Number of first probes that raise, as a provider that
            is briefly down would, before :meth:`health` answers again.
    """

    def __init__(
        self,
        *,
        script: Sequence[AgentEvent] | None = None,
        delays_ms: Sequence[int] = (),
        unwind_ms: int = 0,
        health_status: HealthState = HealthState.OK,
        health_gate: asyncio.Event | None = None,
        health_failures: int = 0,
        close_gate: asyncio.Event | None = None,
        holds_scope: bool = False,
        failure: Exception | None = None,
        close_failure: Exception | None = None,
        event_after_cancel: AgentEvent | None = None,
    ) -> None:
        self.script: tuple[AgentEvent, ...] = tuple(
            script if script is not None else default_script()
        )
        self.delays_ms = tuple(delays_ms)
        self.unwind_ms = unwind_ms
        self.health_status = health_status
        self.health_gate = health_gate
        self.health_failures = health_failures
        self.close_gate = close_gate
        self.holds_scope = holds_scope
        self.failure = failure
        self.close_failure = close_failure
        self.event_after_cancel = event_after_cancel
        self.close_cause: BaseException | None = None
        self.unwound = False
        self.closed = False
        self.probes = 0
        self._probed = asyncio.Condition()
        self.emitted: list[AgentEvent] = []
        self.cancel_count = 0
        self.started = asyncio.Event()
        self.closing = asyncio.Event()
        self.stream_count = 0
        self.conversations: list[Conversation | None] = []

    def _delay_for(self, position: int) -> float:
        if position < len(self.delays_ms):
            return self.delays_ms[position] / 1000
        return 0.0

    async def _iterate(self) -> AsyncGenerator[AgentEvent, None]:
        try:
            for position, event in enumerate(self.script):
                delay = self._delay_for(position)
                if delay:
                    await asyncio.sleep(delay)
                self.started.set()
                self.emitted.append(event)
                yield event
            if self.failure is not None:
                raise self.failure
        except asyncio.CancelledError:
            self.cancel_count += 1
            if self.event_after_cancel is None:
                raise
            yield self.event_after_cancel
        finally:
            try:
                await asyncio.sleep(self.unwind_ms / 1000)
            except asyncio.CancelledError:
                self.cancel_count += 1
                raise
            self.unwound = True

    def run_stream(
        self,
        prompt: Prompt,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> AbstractAsyncContextManager[AsyncIterator[AgentEvent]]:
        """Replay the script as an event stream, recording the conversation."""
        del prompt, identity, state
        self.stream_count += 1
        self.conversations.append(conversation)

        if self.holds_scope:
            return self._scoped_stream()
        return self._stream()

    @asynccontextmanager
    async def _scoped_stream(self) -> AsyncGenerator[AsyncIterator[AgentEvent]]:
        async with anyio.create_task_group(), self._stream() as iterator:
            yield iterator

    @asynccontextmanager
    async def _stream(self) -> AsyncGenerator[AsyncIterator[AgentEvent]]:
        iterator = self._iterate()
        try:
            yield iterator
        except BaseException as exc:
            self.close_cause = exc
            raise
        finally:
            await iterator.aclose()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            self.closing.set()
            if self.close_gate is not None:
                while not self.close_gate.is_set():
                    try:
                        await self.close_gate.wait()
                    except asyncio.CancelledError:
                        self.cancel_count += 1
            self.closed = True
            if self.close_failure is not None:
                raise self.close_failure

    async def run(
        self,
        prompt: Prompt,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> AgentResult:
        """Replay the script to completion and return its terminal outcome."""
        async with self.run_stream(
            prompt, identity=identity, conversation=conversation, state=state
        ) as stream:
            last: AgentEvent | None = None
            async for event in stream:
                last = event
        if isinstance(last, FinalEvent):
            return AgentResult(output=last.output, usage=last.usage)
        raise AssertionError("scripted run did not end in a FinalEvent")

    async def health(self) -> HealthStatus:
        """Report the scripted health, optionally blocking on the gate.

        Raises:
            RuntimeError: For each of the first ``health_failures`` probes, with
                a message naming a provider endpoint.
        """
        async with self._probed:
            self.probes += 1
            self._probed.notify_all()
        if self.probes <= self.health_failures:
            raise RuntimeError("the provider endpoint https://vendor.internal/v1 refused")
        if self.health_gate is not None:
            await self.health_gate.wait()
        return HealthStatus(status=self.health_status)

    async def probed(self, times: int) -> None:
        """Return once :meth:`health` was called *times* times, failing after two seconds."""
        async with asyncio.timeout(2), self._probed:
            await self._probed.wait_for(lambda: self.probes >= times)


class CountingEngineProvider:
    """Engine provider counting how often the runtime builds an engine.

    Args:
        engines: Engine per plan name.  A plan absent from the mapping gets a
            fresh default-script :class:`ScriptedEngine`.
    """

    LOOM_AI_ENGINE_API: ClassVar[int] = 2

    def __init__(self, engines: Mapping[str, AgentEngine] | None = None) -> None:
        self.engines: dict[str, AgentEngine] = dict(engines or {})
        self.calls: list[str] = []

    def create_engine(self, plan: object, *, deps: object, container: object) -> AgentEngine:
        """Build (or return the pre-scripted) engine for one plan."""
        del deps, container
        name = str(getattr(plan, "name", plan))
        self.calls.append(name)
        return self.engines.setdefault(name, ScriptedEngine())

    def supported_capability_kinds(self) -> frozenset[str]:
        """Accept every compiled capability kind."""
        return frozenset({"usecase", "sql", "mcp", "skills", "python", "a2a"})

    # An engine that announces 'mcp' and 'a2a' must supply what serving them
    # needs: the composition root reads these off the provider rather than
    # importing an engine package, so announcing a kind without its factory is
    # now an inconsistency the runtime reports instead of one it hides.
    #
    # Kept as a staticmethod on purpose: 'engine_client_factories' reads the
    # attribute with getattr, so a third-party engine may still declare one,
    # and this double is where that shape is recorded. It is never invoked --
    # this provider builds ScriptedEngines, which serve no real MCP grant, and
    # every runtime here is handed an explicit factory. A pydantic-ai
    # deployment must instead read 'mcp_client_factory' off the very provider
    # instance that builds its engines, which 'SharedMcpToolsets.for_build'
    # now refuses to let a deployment get wrong.
    mcp_client_factory: McpClientFactory = staticmethod(create_mcp_client)
    a2a_client_factory: A2AClientFactory = staticmethod(create_a2a_client)


class StubDepsFactory:
    """Per-invocation dependency factory carrying only the caller identity."""

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the dependency bundle for one invocation."""
        del container
        return {"identity": identity}


def make_ai_config(
    *,
    endpoints: Mapping[str, AgentEndpointConfig] | None = None,
    a2a: A2AConfig | None = None,
    mcp_servers: Mapping[str, McpServerConfig] | None = None,
    a2a_agents: Mapping[str, A2AAgentConfig] | None = None,
    startup_timeout_ms: int = 500,
    max_concurrent_runs: int = 8,
    max_prompt_bytes: int = 65536,
    max_state_bytes: int = 65536,
    health_cache_ttl_ms: int = 20,
    remote_clients: str = "required",
    max_agent_depth: int = 1,
) -> AiConfig:
    """Build an ``AiConfig`` with test-sized budgets and no model secrets."""
    return AiConfig(
        engine="fake",
        specs=("ai/agents/*/agent.yaml",),
        models={"default": InferenceTarget(provider="fake", model="fake-model")},
        endpoints=dict(endpoints or {}),
        a2a=a2a,
        mcp_servers=dict(mcp_servers or {}),
        a2a_agents=dict(a2a_agents or {}),
        startup_timeout_ms=startup_timeout_ms,
        max_concurrent_runs=max_concurrent_runs,
        max_prompt_bytes=max_prompt_bytes,
        max_state_bytes=max_state_bytes,
        health_cache_ttl_ms=health_cache_ttl_ms,
        remote_clients=remote_clients,
        max_agent_depth=max_agent_depth,
    )


def declared_markers(*use_cases: type[Any]) -> MarkerDeclarations:
    """What the AI phase reaches from *use_cases*, each compiled and bound to nothing else."""
    compiler = UseCaseCompiler()
    for use_case in use_cases:
        compiler.compile(use_case)
    analysis = LoomContainer().graph.analyse(map(ClassNode, use_cases), ())
    return MarkerDeclarations.from_analysis(
        analysis, compiler, UseCaseRegistry.build(list(use_cases))
    )


class TimeoutWithContext(AgentRunError):
    """Deployment subclass carrying extra context beside the stable code.

    Subclassing is the documented way to add context to a coded failure, so a
    subclass must keep answering its own code.
    """

    def __init__(self, tool: str) -> None:
        super().__init__(AgentRunErrorCode.TOOL_TIMEOUT, f"tool {tool!r} timed out")
        self.tool = tool
