"""``ai.max_agent_depth``: cycle and depth bounds over the in-flight run chain (T203/T204).

Every run started through ``AgentHost.run`` pushes its own name onto a
task-local chain and pops it in a ``finally`` — this is what a marker-driven
nested run reuses unmodified, so the coverage lives here, one level below the
``AgentHandle`` adapter, where the mechanism this test protects actually
lives.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import anyio
import pytest

from loom.ai.abc import AgentEvent, AgentResult, Conversation, FinalEvent, HealthStatus
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.ai.execution import AgentHost
from loom.core.identity import Identity
from loom.testing import make
from tests.helpers.agent_apps import AgentHostFactory
from tests.helpers.agents import scripted_plan
from tests.helpers.ai import DEFAULT_USAGE, ScopedConsumer, ScriptedEngine, make_ai_config

_OUTER = "outer"
_INNER = "inner"


class _CallbackEngine:
    """Runs one scripted turn, invoking *callback* (if any) before finishing.

    The callback is where a test drives a nested ``host.run`` call from
    inside an in-flight one — the same position a marker-resolved
    ``AgentHandle.run`` call would run from inside a use case a hook or a
    tool invokes.
    """

    def __init__(self, callback: Callable[[], Awaitable[None]] | None = None) -> None:
        self._callback = callback

    def run_stream(
        self,
        prompt: str,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> AbstractAsyncContextManager[AsyncIterator[AgentEvent]]:
        del prompt, identity, conversation, state

        async def _events() -> AsyncIterator[AgentEvent]:
            if self._callback is not None:
                await self._callback()
            yield make(FinalEvent, output={}, usage=DEFAULT_USAGE)

        @asynccontextmanager
        async def _stream() -> AsyncIterator[AsyncIterator[AgentEvent]]:
            yield _events()

        return _stream()

    async def run(
        self,
        prompt: str,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> AgentResult:
        last: AgentEvent | None = None
        async with self.run_stream(
            prompt, identity=identity, conversation=conversation, state=state
        ) as events:
            async for event in events:
                last = event
        assert isinstance(last, FinalEvent)
        return make(AgentResult, output=last.output, usage=last.usage)

    async def health(self) -> HealthStatus:
        return make(HealthStatus, status="ok")

    @classmethod
    def host(
        cls,
        agent_host: AgentHostFactory,
        *,
        max_agent_depth: int,
        outer_callback: Callable[[], Awaitable[None]] | None,
        inner_engine: ScriptedEngine | None = None,
    ) -> AgentHost:
        """Serve the callback as the outer tool and a scripted engine as the inner agent."""
        return agent_host(
            plans=[scripted_plan(_OUTER), scripted_plan(_INNER)],
            config=make_ai_config(max_agent_depth=max_agent_depth),
            engines={
                _OUTER: cls(outer_callback),
                _INNER: inner_engine if inner_engine is not None else cls(),
            },
        )


class TestDefaultDepth:
    """With ``max_agent_depth`` at its default value of one."""

    async def test_a_nested_run_of_another_agent_exceeds_the_depth(
        self,
        identity: Identity,
        agent_host: AgentHostFactory,
    ) -> None:
        """The root run already exhausts the default budget of one."""

        async def _nest() -> None:
            with pytest.raises(AgentRunError) as excinfo:
                await host.run(_INNER, "hello", identity=identity)
            assert excinfo.value.code is AgentRunErrorCode.AGENT_CALL_TOO_DEEP
            # Pins the exact message docs/rest/use-case-dsl.md quotes for
            # AGENT_CALL_TOO_DEEP; edit one without the other and this is the
            # gap the next review catches.
            assert str(excinfo.value) == (
                "agent call chain outer -> inner exceeds ai.max_agent_depth=1"
            )

        host = _CallbackEngine.host(agent_host, max_agent_depth=1, outer_callback=_nest)
        async with host:
            await host.run(_OUTER, "hello", identity=identity)

    async def test_a_nested_run_of_the_same_agent_is_a_cycle(
        self,
        identity: Identity,
        agent_host: AgentHostFactory,
    ) -> None:
        """The same name in the chain is reported as a cycle, not as depth."""

        async def _nest() -> None:
            with pytest.raises(AgentRunError) as excinfo:
                await host.run(_OUTER, "hello", identity=identity)
            assert excinfo.value.code is AgentRunErrorCode.AGENT_CALL_CYCLE
            assert _OUTER in str(excinfo.value)
            # Pins the exact message docs/rest/use-case-dsl.md quotes for
            # AGENT_CALL_CYCLE.
            assert str(excinfo.value) == "agent call cycle detected: outer -> outer"

        host = _CallbackEngine.host(agent_host, max_agent_depth=5, outer_callback=_nest)
        async with host:
            await host.run(_OUTER, "hello", identity=identity)

    async def test_two_consecutive_runs_of_the_same_agent_do_not_contaminate_each_other(
        self,
        identity: Identity,
        agent_host: AgentHostFactory,
    ) -> None:
        """The chain is restored in the 'finally': two non-nested runs do not collide.

        If the restoration were lost, the second run would still see the
        first run's name in the chain and fail as a spurious cycle.
        """
        host = _CallbackEngine.host(agent_host, max_agent_depth=1, outer_callback=None)
        async with host:
            await host.run(_OUTER, "hello", identity=identity)
            await host.run(_OUTER, "hello again", identity=identity)

    async def test_a_failed_run_also_restores_the_chain(
        self,
        identity: Identity,
        agent_host: AgentHostFactory,
    ) -> None:
        """A failure inside the run does not leave the name stuck in the chain."""

        calls = 0

        async def _fail_once() -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("boom")

        host = _CallbackEngine.host(agent_host, max_agent_depth=1, outer_callback=_fail_once)
        async with host:
            with pytest.raises(RuntimeError, match="boom"):
                await host.run(_OUTER, "hello", identity=identity)
            # Same agent, same task: succeeds only if the failed run's name
            # was popped from the chain despite the exception.
            await host.run(_OUTER, "once more", identity=identity)


class TestRaisedDepth:
    """With ``max_agent_depth`` explicitly raised by the operator."""

    async def test_a_nested_run_of_another_agent_fits_the_budget(
        self,
        identity: Identity,
        agent_host: AgentHostFactory,
    ) -> None:
        seen: list[str] = []

        async def _nest() -> None:
            result = await host.run(_INNER, "hello", identity=identity)
            seen.append("nested-ok")
            assert result.output == {}

        host = _CallbackEngine.host(agent_host, max_agent_depth=2, outer_callback=_nest)
        async with host:
            await host.run(_OUTER, "hello", identity=identity)

        assert seen == ["nested-ok"]


class TestNestedCancellation:
    async def test_unwinds_the_inner_run_under_a_recancelling_tool_scope(
        self, identity: Identity, agent_host: AgentHostFactory
    ) -> None:
        inner = ScriptedEngine(delays_ms=(0, 60_000))
        consumer = ScopedConsumer()

        async def call_inner() -> None:
            await host.run(_INNER, "hello", identity=identity)

        async def tool() -> None:
            async with anyio.create_task_group() as group:
                group.start_soon(call_inner)

        host = _CallbackEngine.host(
            agent_host, max_agent_depth=2, outer_callback=tool, inner_engine=inner
        )
        async with host, asyncio.timeout(5):
            task = asyncio.create_task(
                consumer.consume(host.run(_OUTER, "hello", identity=identity))
            )
            await inner.started.wait()
            await anyio.wait_all_tasks_blocked()
            consumer.scope.cancel()
            await task

        assert (inner.cancel_count, inner.unwound, inner.closed) == (1, True, True)
