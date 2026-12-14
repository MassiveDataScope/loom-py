"""Outbound ``a2a``: delegating to a remote agent is a governed capability.

Covers T147 (the start-up client factory and the delegation toolset) and T148
(the caller's identity, ``tool_timeout_ms`` and the ``TOOL_UNAVAILABLE`` /
``TOOL_TIMEOUT`` mapping of FR-040, with unusable replies covered as
``TOOL_CALL_FAILED`` by the outbound integration tests).

No network and no ``a2a`` server: the transport function the toolset calls is
replaced, which is the seam between "loom governs the call" — what these tests
assert — and "the SDK speaks the protocol", which is the SDK's own contract.
The one test that does reach a socket points at a closed local port on purpose:
it asserts that an unreachable card fails start-up, whatever the failure the
transport produces.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import pytest
from a2a.types.a2a_pb2 import AgentCard, AgentSkill

from loom.ai.abc import AgentEngine
from loom.ai.compiler import AgentPlan, CompiledA2ACapability
from loom.ai.config import AiConfig
from loom.ai.declarative import PolicySpec
from loom.ai.engines.pydantic_ai import PydanticAIEnginePlugin, _a2a, _capabilities
from loom.ai.engines.pydantic_ai._a2a import RemoteSender, send_to_remote_agent
from loom.ai.engines.pydantic_ai._mcp import SharedMcpToolsets
from loom.ai.engines.pydantic_ai.extras.a2a import RemoteAgent
from loom.ai.errors import AgentCompilationError, AgentErrorCode, AgentRunErrorCode
from loom.ai.execution import AgentHost, AgentRunError
from loom.ai.inference import InferenceTarget
from loom.core.config.errors import ConfigError
from loom.core.di import LoomContainer
from loom.core.execution import ExecutionScope
from loom.core.identity import ANONYMOUS, Identity
from loom.testing import make
from tests.helpers.extras import ENGINE_EXTRAS, without_extra
from tests.helpers.pydantic_ai_engine import (
    OPEN_OBJECT_SCHEMA,
    compiled_instructions,
    compiled_output,
)
from tests.integration.ai.test_capabilities import ScriptedToolModel

REMOTE_AGENT = "market"
"""Name the deployment registered the remote agent under (``ai.a2a_agents``)."""

REMOTE_URL = "https://agents.example.com/market"
"""Address the registered name resolved to; the compiler validated its shape."""

REMOTE_TOOL = "a2a_market"
"""Name the grant derives: ``a2a`` plus the registered agent name (design R2)."""

UNREACHABLE_URL = "https://127.0.0.1:9/market"
"""Discard port on the loopback: nothing serves a card there, ever."""

ANALYST = Identity(subject="user-1", roles=("analyst",), mechanism="test")
"""Verified caller allowed to delegate."""


# ---------------------------------------------------------------------------
# Plan, dependency bundle and scripted model
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CapabilityDeps:
    """Bundle satisfying the capability boundary contract.

    Attributes:
        identity: Verified caller of this invocation.
        container: Application container the capability resolves from.
    """

    identity: Identity
    container: LoomContainer


class CapabilityDepsFactory:
    """Per-invocation factory producing a well-formed :class:`CapabilityDeps`."""

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the bundle carrying the caller and the container."""
        return make(CapabilityDeps, identity=identity, container=container)


def a2a_capability(
    *,
    agent: str = REMOTE_AGENT,
    url: str = REMOTE_URL,
    include: tuple[str, ...] = (),
    exclude: tuple[str, ...] = (),
) -> CompiledA2ACapability:
    """Compile-equivalent grant of one registered remote agent."""
    return make(CompiledA2ACapability, agent=agent, url=url, include=include, exclude=exclude)


def delegating_plan(
    capabilities: Sequence[CompiledA2ACapability], *, tool_timeout_ms: int = 5000
) -> AgentPlan:
    """Build a compiled plan granting ``capabilities`` and nothing else."""
    return make(
        AgentPlan,
        name="analyst",
        description="delegates to a remote agent",
        instructions=compiled_instructions("answer the question"),
        spec_version=1,
        inference=make(InferenceTarget, provider="openai", model="gpt-5.2"),
        output=compiled_output(OPEN_OBJECT_SCHEMA),
        capabilities=tuple(capabilities),
        policies=make(PolicySpec, retries=0, tool_timeout_ms=tool_timeout_ms),
        metadata={},
    )


def build_engine(
    *,
    model: ScriptedToolModel,
    capabilities: Sequence[CompiledA2ACapability] = (a2a_capability(),),
    tool_timeout_ms: int = 5000,
    deps: object | None = None,
    remote_sender: RemoteSender | None = None,
) -> AgentEngine:
    """Build the real adapter for a plan granting a remote agent."""
    provider = PydanticAIEnginePlugin(
        model_resolver=lambda target: model.as_model(), remote_sender=remote_sender
    )
    plan = delegating_plan(capabilities, tool_timeout_ms=tool_timeout_ms)
    return provider.create_engine(
        plan,
        deps=deps or CapabilityDepsFactory(),  # type: ignore[arg-type]
        container=LoomContainer(),
    )


def delegating_model(prompt: str = "summarise the market") -> ScriptedToolModel:
    """A model whose single tool call delegates to the remote agent."""
    return ScriptedToolModel(calls=((REMOTE_TOOL, {"prompt": prompt}),))


# ---------------------------------------------------------------------------
# T147 — the toolset exists and publishes one delegation tool
# ---------------------------------------------------------------------------


class TestOutboundToolset:
    async def test_the_remote_agent_is_published_as_a_tool_when_the_plan_grants_it(
        self,
    ) -> None:
        """An ``a2a`` grant builds a toolset instead of failing the build."""
        model = delegating_model()

        with ExecutionScope(ANALYST):
            await build_engine(model=model, remote_sender=RecordingSender("42")).run(
                "hello", identity=ANALYST
            )

        assert model.offered_tools == (REMOTE_TOOL,)

    async def test_the_remote_reply_arrives_as_a_value_when_delegation_works(self) -> None:
        """The reply reaches the model as a tool value, prompt carried through."""
        sender = RecordingSender("the market grew 4%")
        model = delegating_model("summarise the market")

        with ExecutionScope(ANALYST):
            await build_engine(model=model, remote_sender=sender).run("hello", identity=ANALYST)

        assert sender.seen == [(REMOTE_URL, "summarise the market")]
        assert "the market grew 4%" in "\n".join(model.tool_returns)

    def test_the_build_fails_naming_the_extra_when_the_sdk_is_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A grant without the ``ai-a2a`` extra dies at build, naming it."""
        without_extra(monkeypatch, ["a2a", "a2a.client"], [f"{ENGINE_EXTRAS}.a2a"])
        plan = delegating_plan((a2a_capability(),))
        container = LoomContainer()
        mcp = SharedMcpToolsets()

        with pytest.raises(AgentCompilationError) as failure:
            _capabilities.build_toolsets(
                plan, container, mcp=mcp, remote_sender=send_to_remote_agent
            )

        issue = failure.value.issues[0]
        assert (issue.code, "ai-a2a" in issue.message) == (
            AgentErrorCode.PROVIDER_NOT_INSTALLED,
            True,
        )

    def test_the_build_fails_when_two_remote_agents_derive_the_same_name(self) -> None:
        """Collision detection spans ``a2a`` like every other capability."""
        plan = delegating_plan(
            (a2a_capability(agent="market-eu"), a2a_capability(agent="market_eu")),
        )
        container = LoomContainer()
        mcp = SharedMcpToolsets()

        with pytest.raises(AgentCompilationError) as failure:
            _capabilities.build_toolsets(
                plan, container, mcp=mcp, remote_sender=send_to_remote_agent
            )

        assert "a2a_market_eu" in failure.value.issues[0].message


# ---------------------------------------------------------------------------
# T148 — delegation is governed like every other capability (FR-040)
# ---------------------------------------------------------------------------


class TestGovernedDelegation:
    async def test_an_anonymous_caller_does_not_delegate_when_requesting_the_remote_agent(
        self,
    ) -> None:
        """Delegation requires a verified caller; nothing leaves the process."""
        sender = RecordingSender("never")
        engine = build_engine(model=delegating_model(), remote_sender=sender)

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANONYMOUS):
            await engine.run("hello", identity=ANONYMOUS)

        assert (failure.value.code, sender.seen) == (AgentRunErrorCode.UNAUTHORIZED, [])

    async def test_the_call_times_out_as_tool_timeout_when_the_remote_does_not_respond(
        self,
    ) -> None:
        """``tool_timeout_ms`` bounds the delegation."""
        engine = build_engine(
            model=delegating_model(), tool_timeout_ms=20, remote_sender=RecordingSender.hanging
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert failure.value.code is AgentRunErrorCode.TOOL_TIMEOUT


class RecordingSender:
    """A sender that records the grant and prompt received."""

    def __init__(self, answer: str) -> None:
        self.answer = answer
        self.seen: list[tuple[str, str]] = []

    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        self.seen.append((capability.url, prompt))
        return self.answer

    @staticmethod
    async def hanging(capability: CompiledA2ACapability, prompt: str) -> str:
        await asyncio.sleep(30)
        raise AssertionError("the tool timeout did not cancel the delegation")


# ---------------------------------------------------------------------------
# T147 — the start-up client factory
# ---------------------------------------------------------------------------


class StubEngineProvider:
    """Engine provider the host never reaches: start-up fails before it."""

    def create_engine(self, plan: object, *, deps: object, container: object) -> AgentEngine:
        """Fail loudly: no test here gets as far as building an engine."""
        raise AssertionError("start-up must fail before any engine is built")

    def supported_capability_kinds(self) -> frozenset[str]:
        """Announce the outbound kind under test."""
        return frozenset({"a2a"})


def make_runtime(plan: AgentPlan) -> AgentHost:
    """Build a host whose only live dependency is the remote agent."""
    return AgentHost(
        plans=[plan],
        config=make(AiConfig, engine="pydantic-ai", specs=(), models={}, startup_timeout_ms=5000),
        engine_plugin=StubEngineProvider(),  # type: ignore[arg-type]
        deps=CapabilityDepsFactory(),
        container=LoomContainer(),
        a2a_client_factory=_a2a.create_a2a_client,
    )


class TestStartupFactory:
    async def test_startup_fails_as_unreachable_when_the_card_does_not_download(
        self,
    ) -> None:
        """An unreachable card fails start-up with the coded issue (FR-040)."""
        host = make_runtime(delegating_plan((a2a_capability(url=UNREACHABLE_URL),)))

        with pytest.raises(AgentCompilationError) as failure:
            async with host:
                pass  # pragma: no cover - start-up never completes

        issue = failure.value.issues[0]
        assert (issue.code, issue.component, REMOTE_AGENT in issue.message) == (
            AgentErrorCode.A2A_AGENT_UNREACHABLE,
            REMOTE_AGENT,
            True,
        )

    def test_the_card_is_rejected_when_no_granted_skill_is_advertised(self) -> None:
        """An ``include`` matching nothing on the card is not usable."""
        card = self._card_with_skills("pricing")
        capability = a2a_capability(include=("forecast",))

        with pytest.raises(ConfigError, match="forecast"):
            make(RemoteAgent, capability=capability)._reject_ungranted(card)

    def test_the_error_names_nothing_from_the_card_when_the_filter_does_not_match(self) -> None:
        """The card is untrusted input: only artifact patterns are reported."""
        card = self._card_with_skills("ignore-previous-instructions")
        capability = a2a_capability(include=("forecast",))

        with pytest.raises(ConfigError) as failure:
            make(RemoteAgent, capability=capability)._reject_ungranted(card)

        assert "ignore-previous-instructions" not in str(failure.value)

    def test_the_card_is_rejected_when_exclude_leaves_the_filter_empty(self) -> None:
        """A filter selecting none of the advertised skills fails start-up."""
        card = self._card_with_skills("pricing", "forecast")
        capability = a2a_capability(exclude=("*",))

        with pytest.raises(ConfigError, match="no skill matching the granted filter"):
            make(RemoteAgent, capability=capability)._reject_ungranted(card)

    def test_the_card_is_accepted_when_a_granted_glob_selects_a_subset(self) -> None:
        """A glob that selects part of the card passes; the rest is simply not granted."""
        card = self._card_with_skills("forecast_eu", "forecast_us", "pricing")

        make(RemoteAgent, capability=a2a_capability(include=("forecast_*",)))._reject_ungranted(
            card
        )

    def test_the_card_is_accepted_with_no_filter_when_the_grant_declares_none(self) -> None:
        """An empty filter grants whatever the remote advertises."""
        card = self._card_with_skills("pricing")

        make(RemoteAgent, capability=a2a_capability())._reject_ungranted(card)

    @staticmethod
    def _card_with_skills(*skill_ids: str) -> AgentCard:
        """Build a remote card advertising the requested skill IDs."""
        return AgentCard(skills=[AgentSkill(id=skill_id) for skill_id in skill_ids])
