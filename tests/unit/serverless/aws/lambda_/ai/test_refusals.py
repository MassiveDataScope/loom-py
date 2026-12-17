"""What a Lambda function refuses of the ``ai`` section, and the agent runtime it hosts.

A Lambda function hosts agents for its use cases, reached through ``Agent()``
and ``Mcp()`` markers, never over HTTP endpoints. It refuses only what it
cannot run: an MCP server spoken to over stdio, a subprocess a frozen
function cannot keep.
"""

from __future__ import annotations

from collections.abc import Callable
from importlib.metadata import EntryPoint
from pathlib import Path
from types import TracebackType
from typing import Any

import pytest
import yaml

from loom.ai.execution import AgentHost
from loom.composition import AppConfig, Project, create_app
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.discovery.scanner import PackageScanner
from loom.core.job.job import Job
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime, LambdaUnservedConfigError
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.serverless.event import ServerlessEvent, ServerlessKey
from tests.helpers.composition import composition_project
from tests.helpers.installed import environment_entry_points
from tests.unit.serverless.aws.lambda_._probe import Probe
from tests.unit.serverless.aws.lambda_._records import WORKER, make_record, with_worker
from tests.unit.serverless.aws.lambda_.http._clients import lambda_client
from tests.unit.serverless.aws.lambda_.http._contract_app import write_contract_project

pytestmark = [
    pytest.mark.timeout(60),
    pytest.mark.filterwarnings("ignore:Celery config section is missing"),
]

_TEST = "test"
_AGENT = "triage"
_AGENTS_GLOB = "agents/*.yaml"
_AGENT_SPEC: dict[str, Any] = {
    "spec_version": 1,
    "name": _AGENT,
    "description": "Sorts an incoming ticket into a queue.",
    "instructions": "Answer with the queue the ticket belongs to.",
    "output": {
        "kind": "json_schema",
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["answer"],
            "properties": {"answer": {"type": "string", "description": "The queue."}},
        },
    },
}
_MODELS = {"default": {"provider": "fake", "model": "fake-model"}}
_AI: dict[str, Any] = {"engine": "fake", "models": _MODELS}
_ENGINE = EntryPoint("fake", "tests.helpers.ai:CountingEngineProvider", "loom.ai.engines")
_STDIO_AI: dict[str, Any] = {
    **_AI,
    "mcp_servers": {"x": {"transport": "stdio", "command": "mcp-server"}},
}
_HTTP_AI: dict[str, Any] = {
    **_AI,
    "mcp_servers": {"x": {"transport": "http", "url": "https://mcp.example.com/mcp"}},
}
_MISSING_MANIFEST = "tests.unit.serverless.aws.lambda_.ai._no_such_manifest"
_UNDISCOVERABLE_APP = {
    "name": "lambda-ai",
    "packages": ["no_such_ai_package"],
}

ProbeFixture = tuple[type[Job[None]], Probe]


def _jobs_project(tmp_path: Path, manifest: str, ai: dict[str, Any]) -> Project:
    """Return a jobs project with configured packages and agents."""
    document = with_worker(
        {"app": {"name": "lambda-ai", "packages": [manifest], "agents": [_AGENTS_GLOB]}, "ai": ai}
    )
    return composition_project(
        ConfigContext.from_dict(document),
        app=AppConfig(name="lambda-ai", entry=WORKER, packages=[manifest], agents=[_AGENTS_GLOB]),
        code_path=tmp_path,
        config_root=tmp_path,
        installed=environment_entry_points().with_entries(_ENGINE),
    )


def _http_project(ai: dict[str, Any]) -> Project:
    """An ``http`` function whose discovery would fail, with the ``ai`` section *ai*."""
    return composition_project(ConfigContext.from_dict({"app": _UNDISCOVERABLE_APP, "ai": ai}))


def _write_agent(code_path: Path) -> None:
    agents = code_path / "agents"
    agents.mkdir(exist_ok=True)
    (agents / f"{_AGENT}.yaml").write_text(yaml.safe_dump(_AGENT_SPEC), encoding="utf-8")


@pytest.fixture
def jobs_manifest(probe: ProbeFixture, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """Supply the probe job and an agent artifact to package discovery."""
    monkeypatch.setattr(
        PackageScanner,
        "discover",
        lambda self, **kwargs: AppComponents(
            models=(), use_cases=(), jobs=(probe[0],), agent_specs=(_AGENTS_GLOB,)
        ),
    )
    _write_agent(tmp_path)
    return "acme_jobs"


@pytest.fixture
def lifetime(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every entry into and exit from an :class:`AgentHost`, in order.

    The engine provider is an in-process double, so the runtime opens no
    network client.
    """
    events: list[str] = []
    enter, exit_ = AgentHost.__aenter__, AgentHost.__aexit__

    async def entered(self: AgentHost) -> AgentHost:
        events.append("enter")
        return await enter(self)

    async def exited(
        self: AgentHost,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        events.append("exit")
        await exit_(self, exc_type, exc, tb)

    monkeypatch.setattr(AgentHost, "__aenter__", entered)
    monkeypatch.setattr(AgentHost, "__aexit__", exited)
    return events


_ENDPOINT = {"enabled": True, "auth": "default"}

_A2A = {"base_url": "https://agents.example.com", "expose": [_AGENT]}


@pytest.mark.usefixtures("island")
class TestLambdaAiRefusals:
    @pytest.mark.parametrize(
        "make_project",
        [
            pytest.param(lambda tmp_path: _http_project(_STDIO_AI), id="http"),
            pytest.param(
                lambda tmp_path: _jobs_project(tmp_path, _MISSING_MANIFEST, _STDIO_AI), id="jobs"
            ),
        ],
    )
    def test_a_stdio_mcp_server_is_refused_before_discovery(
        self, tmp_path: Path, make_project: Callable[[Path], Project]
    ) -> None:
        adapter = LambdaRuntime()

        with pytest.raises(LambdaUnservedConfigError) as raised:
            adapter.recipe(make_project(tmp_path))

        assert raised.value.key == "ai.mcp_servers.x.transport"
        assert "stdio" in str(raised.value)

    def test_a_jobs_function_hosts_agents_without_their_endpoints(
        self, tmp_path: Path, jobs_manifest: str
    ) -> None:
        adapter = LambdaRuntime()

        recipe = adapter.recipe(_jobs_project(tmp_path, jobs_manifest, _HTTP_AI))

        assert (recipe.agents, recipe.agent_endpoints) == (True, False)
        assert recipe.discovered.agent_specs == (_AGENTS_GLOB,)

    @pytest.mark.parametrize(
        ("adapter", "endpoints"),
        [
            pytest.param(LambdaRuntime, False, id="lambda"),
            pytest.param(FastAPIRuntime, True, id="fastapi"),
        ],
    )
    def test_only_fastapi_serves_agent_endpoints(
        self, tmp_path: Path, adapter: Callable[[], Any], endpoints: bool
    ) -> None:
        _write_agent(tmp_path)
        config = write_contract_project(tmp_path, agents=(_AGENTS_GLOB,), ai=_AI)
        project = Project.load(
            config, config_dir=None, environment=_TEST, code_path=None, resolvers=(), caller=_TEST
        )

        recipe = adapter().recipe(project)

        assert (recipe.agents, recipe.agent_endpoints) == (True, endpoints)
        assert recipe.discovered.agent_specs == (_AGENTS_GLOB,)

    def test_a_jobs_function_enters_the_agent_host_once_at_init(
        self, tmp_path: Path, jobs_manifest: str, probe: ProbeFixture, lifetime: list[str]
    ) -> None:
        adapter = LambdaRuntime()
        application = _jobs_project(tmp_path, jobs_manifest, _AI).compose(adapter)

        handler = adapter.mount(application)
        assert lifetime == ["enter"]
        for message_id in ("1", "2"):
            record = make_record(message_id, "a", job_name=probe[0].__qualname__)
            assert handler({"Records": [record]}, None) == {"batchItemFailures": []}
        assert lifetime == ["enter"]
        adapter.close()

        assert lifetime == ["enter", "exit"]
        assert [seen[0] for seen in probe[1].seen] == ["a", "a"]

    def test_an_http_function_enters_the_agent_host_once_at_init(
        self, tmp_path: Path, lifetime: list[str]
    ) -> None:
        _write_agent(tmp_path)
        config = write_contract_project(tmp_path, agents=(_AGENTS_GLOB,), ai=_AI)

        handler = create_app(
            config,
            runtime=LambdaRuntime(),
            environment=_TEST,
            installed=environment_entry_points().with_entries(_ENGINE),
        )
        assert isinstance(handler, LambdaHTTPHandler)
        assert lifetime == ["enter"]
        client = lambda_client(handler)
        statuses = [client("GET", "/items/1").status for _ in range(2)]
        assert lifetime == ["enter"]
        handler.close()

        assert lifetime == ["enter", "exit"]
        assert statuses == [401, 401]

    def test_a_stdio_transport_given_by_an_interpolation_is_refused_before_init(
        self,
        tmp_path: Path,
        jobs_manifest: str,
        lifetime: list[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("LOOM_TEST_MCP_TRANSPORT", "stdio")
        server = {"transport": "${oc.env:LOOM_TEST_MCP_TRANSPORT}", "command": "mcp-server"}
        adapter = LambdaRuntime()
        application = _jobs_project(
            tmp_path, jobs_manifest, {**_AI, "mcp_servers": {"x": server}}
        ).compose(adapter)

        with pytest.raises(LambdaUnservedConfigError) as raised:
            adapter.mount(application)

        assert raised.value.key == "ai.mcp_servers.x.transport"
        assert "stdio" in str(raised.value)
        assert lifetime == []

    @pytest.mark.parametrize(
        ("ai", "keys"),
        [
            pytest.param(_AI, [], id="unset"),
            pytest.param(
                {**_AI, "endpoints": {_AGENT: {**_ENDPOINT, "enabled": False}}}, [], id="disabled"
            ),
            pytest.param(
                {**_AI, "endpoints": {_AGENT: _ENDPOINT, "other": _ENDPOINT}, "a2a": _A2A},
                [f"ai.endpoints.{_AGENT}.enabled", "ai.endpoints.other.enabled", "ai.a2a.expose"],
                id="set",
            ),
        ],
    )
    def test_agent_endpoint_keys_are_warned_once_each_at_init(
        self,
        tmp_path: Path,
        jobs_manifest: str,
        probe: ProbeFixture,
        lifetime: list[str],
        caplog: pytest.LogCaptureFixture,
        ai: dict[str, Any],
        keys: list[str],
    ) -> None:
        adapter = LambdaRuntime()
        application = _jobs_project(tmp_path, jobs_manifest, ai).compose(adapter)

        caplog.clear()
        handler = adapter.mount(application)
        for message_id in ("1", "2"):
            handler(
                {"Records": [make_record(message_id, "a", job_name=probe[0].__qualname__)]}, None
            )
        adapter.close()

        ignored = [
            (record.name, getattr(record, ServerlessKey.CONFIG_KEY))
            for record in caplog.records
            if record.msg == ServerlessEvent.AGENT_ENDPOINT_IGNORED
        ]
        assert sorted(ignored) == [
            ("loom.serverless.aws.lambda_.handler", key) for key in sorted(keys)
        ]
