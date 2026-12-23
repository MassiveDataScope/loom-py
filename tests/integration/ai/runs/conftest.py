"""One host serving one agent with an MCP grant, and Alice calling its HTTP endpoints."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Unpack

import pytest
from starlette.middleware import Middleware

from loom.ai.abc import AgentEngine
from loom.ai.compiler import CompiledA2ACapability, CompiledMcpCapability, CompiledPythonCapability
from loom.ai.config import AiConfig
from loom.ai.engines.pydantic_ai._a2a import RemoteSender
from loom.ai.engines.pydantic_ai._mcp import SharedMcpToolsets
from loom.ai.execution import AgentHost, UseCaseMcpGrant
from loom.core.di import LoomContainer
from loom.core.observability.observability import Observability
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import main_repository
from loom.http.auth.abc import Authenticator
from loom.testing import make
from tests.helpers.a2a import REMOTE_TOOL, RecordingSender, a2a_capability
from tests.helpers.agent_apps import AgentConfigFactory, AgentConfigFields, AgentHostFactory
from tests.helpers.agents import (
    ACTIVE_ENDPOINT,
    CapabilityDepsFactory,
    RecordingMcpSession,
    StubMcpClient,
    make_mcp_capability,
    make_mcp_servers,
)
from tests.helpers.asgi import FixedIdentityMiddleware
from tests.helpers.authenticators import AcceptingAuthenticator
from tests.helpers.lifecycle import EventCollector
from tests.helpers.pydantic_ai_engine import ScriptedToolModel, ToolCalls

from .doubles import (
    AGENT,
    ALICE,
    PLANS,
    SERVER,
    TOOL,
    MakeRuntime,
    alice_guard,
)


@pytest.fixture
def session() -> RecordingMcpSession:
    return RecordingMcpSession(tools=(TOOL,), results={TOOL: {"orders": 1}})


@pytest.fixture
def mcp_clients(session: RecordingMcpSession) -> Mapping[str, StubMcpClient]:
    """The CRM server's stub client, serving the recording session."""
    return {SERVER: StubMcpClient(label="crm", session=session, log=[])}


@pytest.fixture
def use_case_grants() -> Sequence[UseCaseMcpGrant]:
    """The one use case granted the CRM tool."""
    return (
        UseCaseMcpGrant(
            capability=make_mcp_capability(SERVER, include=(TOOL,)),
            usecase="acme.find_orders",
            parameter="crm",
        ),
    )


@pytest.fixture
def agent_config(agent_config: AgentConfigFactory) -> AgentConfigFactory:
    """The ``ai:`` section opting the one agent in, with the CRM server declared."""

    def build(**fields: Unpack[AgentConfigFields]) -> AiConfig:
        defaults: AgentConfigFields = {
            "endpoints": {AGENT: ACTIVE_ENDPOINT},
            "mcp_servers": make_mcp_servers(SERVER),
        }
        return agent_config(**(defaults | fields))

    return build


@pytest.fixture
def agent_middleware() -> Sequence[Middleware]:
    """Alice calls every request."""
    return (Middleware(FixedIdentityMiddleware, identity=ALICE),)


@pytest.fixture
def agent_authenticator() -> Authenticator | None:
    """The authenticator the agent endpoints are handed."""
    return AcceptingAuthenticator(ALICE)


@pytest.fixture
def make_runtime(agent_host: AgentHostFactory, agent_config: AgentConfigFactory) -> MakeRuntime:
    """Build a host, not entered, serving *engine* as the one agent."""

    def build(engine: AgentEngine) -> AgentHost:
        return agent_host(config=agent_config(), plans=PLANS, engines={AGENT: engine})

    return build


@pytest.fixture
def backend_calls() -> list[str]:
    return []


@pytest.fixture
def python_grant(backend_calls: list[str]) -> tuple[CompiledPythonCapability, str, None, list[str]]:
    return ToolCalls(backend_calls).python_grant(), "ping", None, backend_calls


@pytest.fixture
def mcp_grant(
    backend_calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> tuple[CompiledMcpCapability, str, None, list[str]]:
    monkeypatch.setattr(SharedMcpToolsets, "for_build", ToolCalls(backend_calls).mcp_tools)
    return (
        make(CompiledMcpCapability, server="tools", url="https://tools.internal/mcp"),
        "remote_ping",
        None,
        backend_calls,
    )


@pytest.fixture
def a2a_grant() -> tuple[CompiledA2ACapability, str, RemoteSender, list[tuple[str, str]]]:
    sender = RecordingSender("42")
    return a2a_capability(), REMOTE_TOOL, sender, sender.seen


@pytest.fixture(params=["python", "mcp", "a2a"], ids=str)
def carrier(request: pytest.FixtureRequest) -> Any:
    """Build Alice's carrier over one granted toolset, with the backend's calls and tool spans."""
    recorder = EventCollector()
    container = LoomContainer(classify_key=classify_key, implicit=main_repository)
    container.register_instance(Observability, Observability([recorder]))
    capability, tool, remote_sender, calls = request.getfixturevalue(f"{request.param}_grant")
    model = ScriptedToolModel(calls=((tool, {"prompt": "p"} if tool == REMOTE_TOOL else {}),))
    engine: Any = model.engine(
        capabilities=(capability,),
        container=container,
        deps=CapabilityDepsFactory(),
        remote_sender=remote_sender,
    )
    access = engine.native(identity=ALICE, guard=alice_guard)
    return access.native, access.guard, calls, recorder
