"""Fixtures of the agent runtime tests; their fakes live in :mod:`tests.helpers.agents`."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any

import msgspec
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.ai.abc import AgentEngine
from loom.ai.compiler import AgentCompiler, AgentPlan, CompiledMcpCapability
from loom.ai.config import AiConfig, McpServerConfig
from loom.ai.declarative import AgentSpecV1, JsonSchemaOutput, McpCapability
from loom.ai.engines.pydantic_ai import PydanticAIEnginePlugin
from loom.ai.errors import AgentCompilationError, AgentCompilationIssue
from loom.ai.execution import AgentHost
from loom.ai.inference import InferenceTarget
from loom.composition import create_app as compose_app
from loom.core.di import LoomContainer
from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.model.redaction import RedactedMap
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.use_case.registry import UseCaseRegistry
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.testing import make
from tests.helpers.agent_apps import (
    AgentHostFactory,
    EngineHostFactory,
    RemoteHostFactory,
    StdioHostFactory,
)
from tests.helpers.agent_entry_points import (
    FAKE_ENGINE,
    AiProjectWriter,
    CreateAiApp,
    JwtRestSection,
    StartIssues,
)
from tests.helpers.agents import (
    AGENT,
    CANARY,
    STDIO_AGENT,
    STDIO_SERVER_NAME,
    TEST_POLICIES,
    CapabilityDepsFactory,
    MarkerExecutor,
    ScriptedToolModel,
    StubClients,
    make_mcp_servers,
    scripted_plan,
)
from tests.helpers.ai import ScriptedEngine, make_ai_config


class _CloseGate(asyncio.Event):
    """Gate one engine close and remember the run it holds."""

    run: asyncio.Task[Any] | None = None

    async def wait(self) -> bool:
        self.run = asyncio.current_task()
        return await super().wait()


@pytest.fixture
async def close_gate() -> AsyncIterator[asyncio.Event]:
    """Release a blocked engine close during teardown."""
    gate = _CloseGate()
    yield gate
    gate.set()
    if gate.run is not None:
        async with asyncio.timeout(5):
            await asyncio.wait((gate.run,))


@pytest.fixture
def stalled_close_host(
    agent_host: AgentHostFactory, close_gate: asyncio.Event
) -> tuple[AgentHost, ScriptedEngine]:
    """Serve one stalled engine and one healthy engine through a single run slot."""
    engine = ScriptedEngine(delays_ms=(0, 60_000), close_gate=close_gate)
    return (
        agent_host(
            config=make_ai_config(max_concurrent_runs=1),
            plans=[
                scripted_plan(
                    "stalled", policies=msgspec.structs.replace(TEST_POLICIES, tool_timeout_ms=10)
                ),
                scripted_plan("ready"),
            ],
            engines={"stalled": engine, "ready": ScriptedEngine()},
        ),
        engine,
    )


@pytest.fixture
def engine_host(agent_host: AgentHostFactory) -> EngineHostFactory:
    """Build hosts, not entered, serving each engine as the agent of its name."""

    def build(engines: Mapping[str, AgentEngine]) -> AgentHost:
        plans = [scripted_plan(name) for name in engines]
        return agent_host(config=make_ai_config(), plans=plans, engines=engines)

    return build


@pytest.fixture
def remote_host(agent_host: AgentHostFactory) -> RemoteHostFactory:
    """Build hosts, not entered, over one plan and local stub remote clients only."""
    no_clients: StubClients = MappingProxyType({})

    def build(
        plan: AgentPlan,
        *,
        mcp_clients: StubClients | None = no_clients,
        a2a_clients: StubClients | None = no_clients,
        remote_clients: str = "required",
        startup_timeout_ms: int = 500,
    ) -> AgentHost:
        config = make_ai_config(
            mcp_servers=make_mcp_servers(*(mcp_clients or {})),
            remote_clients=remote_clients,
            startup_timeout_ms=startup_timeout_ms,
        )
        return agent_host(
            config=config, plans=(plan,), mcp_clients=mcp_clients, a2a_clients=a2a_clients
        )

    return build


_STDIO_SERVER = str(Path(__file__).parent / "mcp_stdio_server.py")

_ANSWER_SCHEMA: Mapping[str, Any] = MappingProxyType(
    {
        "type": "object",
        "additionalProperties": False,
        "required": ["answer"],
        "properties": {"answer": {"type": "string"}},
    }
)


@pytest.fixture
def stdio_server_pid(tmp_path: Path) -> Path:
    """File the stdio MCP server writes its pid to before it serves."""
    return tmp_path / "server.pid"


@pytest.fixture
def stdio_server(stdio_server_pid: Path) -> CompiledMcpCapability:
    """An MCP capability served by ``mcp_stdio_server.py``, spawned as a child process."""
    return CompiledMcpCapability(
        server=STDIO_SERVER_NAME,
        transport="stdio",
        command=sys.executable,
        args=(_STDIO_SERVER, str(stdio_server_pid), "recovery"),
        timeout_ms=5_000,
    )


@pytest.fixture
def stdio_host(stdio_server_pid: Path, container: LoomContainer) -> StdioHostFactory:
    """Build hosts, not entered, as the composition root does, over the stdio MCP server.

    The real compiler compiles the agent, and the MCP client factory is read off
    the pydantic-ai provider, as ``create_app`` does, so the start-up session and
    the run's toolset are one shared connection per server.
    """

    def build(
        capability: McpCapability,
        model: ScriptedToolModel,
        *,
        command: str = sys.executable,
        env: Mapping[str, str] | None = None,
        remote_clients: str = "required",
    ) -> AgentHost:
        config = AiConfig(
            engine="pydantic-ai",
            specs=(),
            models={"default": InferenceTarget(provider="fake", model="fake-model")},
            mcp_servers={
                STDIO_SERVER_NAME: McpServerConfig(
                    transport="stdio",
                    command=command,
                    args=(_STDIO_SERVER, str(stdio_server_pid), CANARY),
                    env=None if env is None else RedactedMap(env),
                )
            },
            remote_clients=remote_clients,
            startup_timeout_ms=30000,
            health_cache_ttl_ms=5000,
        )
        provider = PydanticAIEnginePlugin(model_resolver=lambda target: model.as_model())
        spec = AgentSpecV1(
            spec_version=1,
            name=STDIO_AGENT,
            description="Reads the order server on behalf of the caller.",
            instructions="Answer using only the granted tools.",
            output=JsonSchemaOutput(schema=dict(_ANSWER_SCHEMA)),
            capabilities=(capability,),
        )
        compiler = AgentCompiler(
            config=config,
            registry=UseCaseRegistry.build([]),
            supported_kinds=provider.supported_capability_kinds(),
        )
        plan = compiler.compile(spec, source_path=f"ai/agents/{STDIO_AGENT}/agent.yaml")
        return AgentHost(
            plans=[plan],
            config=config,
            engine_plugin=provider,
            deps=CapabilityDepsFactory(),
            container=container,
            mcp_client_factory=provider.mcp_client_factory,
        )

    return build


@pytest.fixture
def lifecycle_log() -> list[str]:
    """Shared open/close log every stub MCP client appends to."""
    return []


@pytest.fixture
def caller() -> Identity:
    """Verified caller every run in this module executes as."""
    return make(Identity, subject="clerk-1", roles=("clerk",), mechanism="test")


@pytest.fixture
def marker_executor() -> MarkerExecutor:
    """Compile the use cases a marker test invokes and build the real executor over them."""

    def build(*use_cases: type[Compilable]) -> tuple[UseCaseCompiler, UseCaseExecutor]:
        compiler = UseCaseCompiler()
        for use_case in use_cases:
            compiler.compile(use_case)
        return compiler, UseCaseExecutor(compiler)

    return build


@pytest.fixture
def jwt_rest(tmp_path: Path) -> JwtRestSection:
    """Build ``app.rest`` sections verifying HS256 tokens, with no audience unless given."""
    secret_path = tmp_path / "hs.key"
    secret_path.write_text("integration-test-secret-of-32-bytes!", encoding="utf-8")

    def build(**jwt: Any) -> dict[str, Any]:
        return {"auth": {"jwt": {"algorithms": ["HS256"], **jwt, "secret_path": str(secret_path)}}}

    return build


@pytest.fixture
def create_ai_app(installed: InstalledEntryPoints) -> CreateAiApp:
    """Build the FastAPI application of a configuration served by the in-process engine."""

    def create(config_path: str) -> FastAPI:
        return compose_app(
            config_path, runtime=FastAPIRuntime(), installed=installed.with_entries(FAKE_ENGINE)
        )

    return create


@pytest.fixture
def start_issues(ai_project: AiProjectWriter) -> StartIssues:
    """Start a project whose one agent grants a capability; return the start-up issues."""

    def start(capability: Mapping[str, Any], **ai: Any) -> Sequence[AgentCompilationIssue]:
        config_path = ai_project({AGENT: {"capabilities": [capability]}}, **ai)
        with pytest.raises(AgentCompilationError) as failure, TestClient(create_app(config_path)):
            pass  # pragma: no cover - start-up never completes
        return failure.value.issues

    return start


@pytest.fixture
def remote_answer() -> Callable[[dict[str, Any]], Awaitable[str]]:
    """Make one real SDK send to a stub 0.3 reply."""

    pytest.importorskip("a2a.client")
    from tests.helpers.a2a import A2AStub

    return A2AStub.answer
