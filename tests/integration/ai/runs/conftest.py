"""One host serving one agent with an MCP grant, and Alice calling its HTTP endpoints."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Unpack

import pytest
from starlette.middleware import Middleware

from loom.ai.abc import AgentEngine
from loom.ai.config import AiConfig
from loom.ai.execution import AgentHost, UseCaseMcpGrant
from loom.http.auth.abc import Authenticator
from tests.helpers.agent_apps import AgentConfigFactory, AgentConfigFields, AgentHostFactory
from tests.helpers.agents import (
    RecordingMcpSession,
    StubMcpClient,
    make_endpoint,
    make_mcp_capability,
    make_mcp_servers,
)

from .doubles import (
    AGENT,
    PLANS,
    SERVER,
    TOOL,
    AcmeAuthenticator,
    AcmeIdentityMiddleware,
    MakeRuntime,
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
            "endpoints": {AGENT: make_endpoint()},
            "mcp_servers": make_mcp_servers(SERVER),
        }
        return agent_config(**(defaults | fields))

    return build


@pytest.fixture
def agent_middleware() -> Sequence[Middleware]:
    """Alice calls every request."""
    return (Middleware(AcmeIdentityMiddleware),)


@pytest.fixture
def agent_authenticator() -> Authenticator | None:
    """The authenticator the agent endpoints are handed."""
    return AcmeAuthenticator()  # type: ignore[return-value]


@pytest.fixture
def make_runtime(agent_host: AgentHostFactory, agent_config: AgentConfigFactory) -> MakeRuntime:
    """Build a host, not entered, serving *engine* as the one agent."""

    def make(engine: AgentEngine) -> AgentHost:
        return agent_host(config=agent_config(), plans=PLANS, engines={AGENT: engine})

    return make
