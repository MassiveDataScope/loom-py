"""An agent run is an execution acting as its caller, opened by the host around the run."""

from __future__ import annotations

from loom.core.execution import ExecutionContext
from loom.core.identity import IdentityContext
from tests.helpers.agent_apps import AGENTS_PREFIX, AgentAppFactory

from .doubles import AGENT, ALICE, PLANS, AcmeActingEngine, MakeRuntime


class TestARun:
    async def test_acts_as_its_caller_while_the_engine_produces_events(
        self, make_runtime: MakeRuntime
    ) -> None:
        engine = AcmeActingEngine()

        async with make_runtime(engine) as host:
            await host.run(AGENT, "p", identity=ALICE)

        assert engine.acting == [ALICE, ALICE]
        assert engine.in_execution == [True, True]
        assert ExecutionContext.find_current() is None
        assert IdentityContext.current().caller is None

    async def test_a_streamed_run_acts_as_its_caller_until_the_stream_is_closed(
        self, make_runtime: MakeRuntime
    ) -> None:
        engine = AcmeActingEngine()

        async with make_runtime(engine) as host:
            async with host.run_stream(AGENT, "p", identity=ALICE) as events:
                inside = [ExecutionContext.find_current() is not None async for _ in events]
            after = ExecutionContext.find_current()

        assert inside == [True, True]
        assert engine.acting == [ALICE, ALICE]
        assert after is None


class TestTheHttpStream:
    async def test_runs_as_the_request_caller_with_no_execution_opened_by_the_endpoint(
        self, agent_app: AgentAppFactory
    ) -> None:
        engine = AcmeActingEngine()

        async with agent_app(plans=PLANS, engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

        assert response.status_code == 200
        assert "event: final" in response.text
        assert engine.acting == [ALICE, ALICE]
