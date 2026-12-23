"""An agents-only application serves a use case with no persistence (AC4).

Drives the real :func:`loom.composition.create_app`, serving FastAPI, over a package that
declares one keyed use case and one agent — no models, no interfaces, no
``stores`` section but ``stores.default.backend: none``. The engine provider is
defined here and does what a real engine does with a ``usecase`` grant: it
builds the per-invocation bundle through the ``DepsFactory`` it was handed and
runs the granted use case through the bundle's invoker, so the call travels the
kernel executor exactly as in production.

``ScriptedEngine`` (conftest) discards ``deps``/``container`` and the
``RecordingInvoker`` of ``test_capabilities.py`` bypasses the executor, so
neither can prove this path.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any

import jwt as pyjwt
import pytest
import yaml
from fastapi.testclient import TestClient

from loom.ai.abc import (
    AgentEvent,
    AgentResult,
    AgentUsage,
    Conversation,
    DepsFactory,
    FinalEvent,
    HealthStatus,
)
from loom.composition import create_app
from loom.core.di.container import LoomContainer
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.http.fastapi.runtime import FastAPIRuntime
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import ExecutorCommits
from tests.integration.ai._agents_only_pkg import PINGS, PingUseCase

_PACKAGE = "tests.integration.ai._agents_only_pkg"
_ENGINE_NAME = "agentsonly-inprocess-fake"
_AGENT = "ping-agent"
_GROUP = "loom.ai.engines"
_SECRET = "agents-only-integration-secret-of-32-bytes"
_AUDIENCE = "loom-api"

_AGENT_SPEC: dict[str, Any] = {
    "spec_version": 1,
    "name": _AGENT,
    "description": "Pings the application and reports the reply.",
    "instructions": "Run the ping operation and report its reply verbatim.",
    "output": {
        "kind": "json_schema",
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["answer"],
            "properties": {"answer": {"type": "string", "description": "Ping reply."}},
        },
    },
    "capabilities": [{"kind": "usecase", "keys": ["ping"]}],
}


class _PingEngine:
    """Engine that runs the granted use case through the bundle's invoker.

    Attributes:
        executor: The kernel executor observed through the invoker of the last
            built bundle; ``None`` until the first run.
    """

    def __init__(self, deps: DepsFactory, container: LoomContainer) -> None:
        self._deps = deps
        self._container = container
        self.executor: UseCaseExecutor | None = None

    @asynccontextmanager
    async def run_stream(
        self,
        prompt: str,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> AsyncIterator[AsyncIterator[AgentEvent]]:
        del prompt, conversation, state
        yield self._events(identity)

    async def _events(self, identity: Identity) -> AsyncIterator[AgentEvent]:
        bundle: Any = self._deps.build(identity, self._container)
        self.executor = bundle.invoker.executor
        reply = await bundle.invoker.invoke(PingUseCase)
        yield FinalEvent(
            output={"answer": reply},
            usage=AgentUsage(input_tokens=1, output_tokens=1, requests=1, duration_ms=0),
        )

    async def run(self, prompt: str, *, identity: Identity) -> AgentResult:
        async with self.run_stream(prompt, identity=identity) as stream:
            last: AgentEvent | None = None
            async for event in stream:
                last = event
        if isinstance(last, FinalEvent):
            return AgentResult(output=last.output, usage=last.usage)
        raise AssertionError("engine did not end in a FinalEvent")

    async def health(self) -> HealthStatus:
        return HealthStatus(status="ok")


class _EngineProvider:
    """Provider keeping ``deps``/``container`` and exposing the engines it built."""

    LOOM_AI_ENGINE_API = 2
    engines: list[_PingEngine] = []

    def create_engine(
        self, plan: object, *, deps: DepsFactory, container: LoomContainer
    ) -> _PingEngine:
        del plan
        engine = _PingEngine(deps, container)
        type(self).engines.append(engine)
        return engine

    def supported_capability_kinds(self) -> frozenset[str]:
        return frozenset({"usecase"})


_PING_ENGINE = EntryPoint(_ENGINE_NAME, f"{__name__}:_EngineProvider", _GROUP)


@pytest.fixture
def ping_engine() -> None:
    """Start the in-process engine ``ai.engine`` resolves to with a clean log."""
    _EngineProvider.engines.clear()
    PINGS.clear()


@pytest.fixture
def executed() -> Iterator[list[object]]:
    """Record the use-case types the executor plans on the TestClient thread."""
    code = UseCaseExecutor._plan_for.__code__  # noqa: SLF001
    with CallCounter(code, argument="uc_type") as calls:
        yield calls.receivers


def _write_project(tmp_path: Path) -> str:
    """Write the agent artifact, the JWT secret and the YAML config; return the config path.

    A ``usecase`` grant refuses anonymous callers at compile time, so the
    endpoint is verified by the same HS256/``aud`` gate ``test_auto_gate.py``
    boots with.
    """
    agents = tmp_path / "agents"
    agents.mkdir()
    (agents / f"{_AGENT}.yaml").write_text(yaml.safe_dump(_AGENT_SPEC), encoding="utf-8")
    secret_path = tmp_path / "hs.key"
    secret_path.write_text(_SECRET, encoding="utf-8")
    config: dict[str, Any] = {
        "secrets": {"jwt": {"file": str(secret_path)}},
        "app": {
            "name": "agentsonly-inprocess-demo",
            "code_path": str(tmp_path),
            "packages": [_PACKAGE],
            "agents": ["agents/*.yaml"],
            "rest": {
                "auth": {
                    "jwt": {
                        "secret": "${secrets:jwt}",
                        "algorithms": ["HS256"],
                        "audience": _AUDIENCE,
                    }
                }
            },
        },
        "stores": {"default": {"backend": "none"}},
        "ai": {
            "engine": _ENGINE_NAME,
            "models": {"default": {"provider": "fake", "model": "fake-model"}},
            "endpoints": {_AGENT: {"enabled": True, "auth": "identity"}},
        },
    }
    config_path = tmp_path / "app.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(config_path)


def _bearer() -> dict[str, str]:
    """Mint one HS256 token the configured gate accepts."""
    token = pyjwt.encode(
        {"sub": "operator-1", "aud": _AUDIENCE, "exp": int(time.time()) + 3600},
        _SECRET,
        algorithm="HS256",
    )
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.usefixtures("ping_engine")
class TestAgentsOnlyApp:
    """AC4: a package of use cases and agents alone serves them without persistence."""

    def test_the_agent_runs_the_use_case_through_the_executor_without_a_uow(
        self, tmp_path: Path, executed: list[object], installed: InstalledEntryPoints
    ) -> None:
        """The endpoint answers, the side effect happens once, and no UoW is involved."""
        config_path = _write_project(tmp_path)
        app = create_app(
            config_path, runtime=FastAPIRuntime(), installed=installed.with_entries(_PING_ENGINE)
        )

        with TestClient(app) as client:
            response = client.post(
                f"/agents/{_AGENT}/run", json={"prompt": "ping"}, headers=_bearer()
            )

        assert response.status_code == 200, response.text
        assert response.json()["output"] == {"answer": "pong"}
        assert PINGS == ["pong"]
        assert executed == [PingUseCase]
        (engine,) = _EngineProvider.engines
        assert isinstance(engine.executor, UseCaseExecutor)
        assert ExecutorCommits(engine.executor).coordinator is None
