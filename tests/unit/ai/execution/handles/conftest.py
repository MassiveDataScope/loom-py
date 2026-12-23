"""A host granting one agent an ``mcp`` server and a ``sql`` connection, and both resolvers."""

from __future__ import annotations

from typing import Any

import pytest

from loom.ai.abc import AgentHandle, McpHandle
from loom.ai.execution import AgentHost, UseCaseMcpGrant
from loom.ai.execution._handle import AgentMarkerResolver, McpMarkerResolver
from loom.core.bootstrap import Kernel
from loom.core.di import LoomContainer
from loom.core.di.scope import Scope
from loom.core.stores.sql.config import SqlConnectionConfig
from loom.core.use_case import Agent, Mcp
from loom.testing import make
from tests.helpers.agents import (
    CountingMcpClientFactory,
    RecordingMcpSession,
    RefusingMcpClient,
    StubMcpClient,
    make_mcp_capability,
    make_mcp_servers,
    scripted_plan,
)
from tests.helpers.ai import CountingEngineProvider, StubDepsFactory, make_ai_config
from tests.helpers.sql import make_sql_config

from .doubles import (
    AGENT,
    CONNECTION,
    SERVER,
    TOOL,
    AcmeEngine,
    AcmeSqlService,
    analyst_sql_capability,
)


@pytest.fixture
def session() -> RecordingMcpSession:
    return RecordingMcpSession(
        tools=(TOOL, "delete_orders"), schemas=(TOOL,), results={TOOL: {"orders": 1}}
    )


@pytest.fixture
def engine() -> AcmeEngine:
    return AcmeEngine()


@pytest.fixture
def sql_service() -> AcmeSqlService:
    return AcmeSqlService()


@pytest.fixture
def make_runtime(session: RecordingMcpSession, engine: AcmeEngine) -> Any:
    """Build the host, not entered; ``reachable=False`` tolerates the server as down."""

    def build(*, reachable: bool = True, use_case_servers: tuple[str, ...] = (SERVER,)) -> Any:
        client = (
            StubMcpClient(label="crm", session=session, log=[])
            if reachable
            else RefusingMcpClient()
        )
        return AgentHost(
            plans=[
                scripted_plan(
                    AGENT,
                    capabilities=(
                        make_mcp_capability(SERVER, include=("find_*",)),
                        analyst_sql_capability(),
                    ),
                )
            ],
            config=make_ai_config(
                mcp_servers=make_mcp_servers(SERVER),
                remote_clients="required" if reachable else "optional",
            ),
            engine_plugin=CountingEngineProvider(engines={AGENT: engine}),  # type: ignore[dict-item]
            deps=StubDepsFactory(),
            container=LoomContainer(),
            mcp_client_factory=CountingMcpClientFactory({SERVER: client}),
            sql_config=make_sql_config(**{CONNECTION: make(SqlConnectionConfig)}),
            use_case_mcp=tuple(
                UseCaseMcpGrant(
                    capability=make_mcp_capability(server, include=("find_*",)),
                    usecase="acme.find_orders",
                    parameter="crm",
                )
                for server in use_case_servers
            ),
        )

    return build


@pytest.fixture
def host(make_runtime: Any) -> AgentHost:
    return make_runtime()  # type: ignore[no-any-return]


@pytest.fixture
def agent_resolver(host: AgentHost, sql_service: AcmeSqlService) -> AgentMarkerResolver:
    return AgentMarkerResolver(host, sql_query_service=sql_service, observability=None)


@pytest.fixture
def mcp_resolver(host: AgentHost) -> McpMarkerResolver:
    return McpMarkerResolver(host, observability=None)


@pytest.fixture
def triage(agent_resolver: AgentMarkerResolver) -> Any:
    """The handle ``Agent(AGENT)`` resolves to."""
    return agent_resolver.resolve(Agent(AGENT), AgentHandle[dict[str, Any]])


@pytest.fixture
def crm(mcp_resolver: McpMarkerResolver) -> Any:
    """The handle ``Mcp(SERVER, include=["find_*"])`` resolves to."""
    return mcp_resolver.resolve(Mcp(SERVER, include=["find_*"]), McpHandle)


@pytest.fixture
def backend_calls(
    engine: AcmeEngine, session: RecordingMcpSession, sql_service: AcmeSqlService
) -> Any:
    """Count every call that reached a backend: a run, a tool call or a query."""

    def count() -> int:
        return len(engine.identities) + len(session.calls) + len(sql_service.calls)

    return count


@pytest.fixture
def kernel(agent_resolver: AgentMarkerResolver, mcp_resolver: McpMarkerResolver) -> Kernel:
    from .test_isolation import AcmeAdviseUseCase, AcmeAdvisor, AcmeGates

    gates = AcmeGates()

    def module(container: LoomContainer) -> None:
        container.register(AcmeAdvisor, AcmeAdvisor, scope=Scope.APPLICATION)
        container.register_instance(AcmeGates, gates)

    return Kernel.create(
        config=object(),
        use_cases=(AcmeAdviseUseCase,),
        modules=(module,),
        agent_resolver=agent_resolver,
        mcp_resolver=mcp_resolver,
    )
