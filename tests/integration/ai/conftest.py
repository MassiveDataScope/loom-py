"""Fixtures of the agent runtime tests; their fakes live in :mod:`tests.helpers.agents`."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from loom.ai.abc import AgentEngine
from loom.ai.errors import AgentCompilationError, AgentCompilationIssue
from loom.ai.execution import AgentHost
from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.http.fastapi.app import create_app
from loom.testing import make
from tests.helpers.agent_apps import AgentHostFactory, EngineHostFactory
from tests.helpers.agent_entry_points import AiProjectWriter, JwtRestSection, StartIssues
from tests.helpers.agents import AGENT, MarkerExecutor, Until, scripted_plan
from tests.helpers.ai import make_ai_config


@pytest.fixture
def engine_host(agent_host: AgentHostFactory) -> EngineHostFactory:
    """Build hosts, not entered, serving each engine as the agent of its name."""

    def build(engines: Mapping[str, AgentEngine]) -> AgentHost:
        plans = [scripted_plan(name) for name in engines]
        return agent_host(config=make_ai_config(), plans=plans, engines=engines)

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
def start_issues(ai_project: AiProjectWriter) -> StartIssues:
    """Start a project whose one agent grants a capability; return the start-up issues."""

    def start(capability: Mapping[str, Any], **ai: Any) -> Sequence[AgentCompilationIssue]:
        config_path = ai_project({AGENT: {"capabilities": [capability]}}, **ai)
        with pytest.raises(AgentCompilationError) as failure, TestClient(create_app(config_path)):
            pass  # pragma: no cover - start-up never completes
        return failure.value.issues

    return start


@pytest.fixture
def until() -> Until:
    """Poll a predicate until it holds, for at most two seconds.

    What these tests wait for happens on another task or process, such as a
    host's first health probe or an MCP server process starting, so a test
    polls for it rather than sleeping a fixed time.
    """

    async def poll(predicate: Callable[[], bool]) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2.0
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.005)
        raise AssertionError("the host never reached the expected state")

    return poll
