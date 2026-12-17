"""What a Lambda function refuses of the ``ai`` section, and the agent runtime it hosts.

A Lambda function hosts agents for its use cases, reached through ``Agent()``
and ``Mcp()`` markers, never over HTTP endpoints. It refuses only what it
cannot run: an MCP server spoken to over stdio, a subprocess a frozen
function cannot keep.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from loom.composition import Project, create_app
from loom.core.job.job import Job
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime, LambdaUnservedConfigError
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.serverless.event import ServerlessEvent, ServerlessKey
from tests.helpers.installed import environment_entry_points
from tests.unit.serverless.aws.lambda_._probe import Probe
from tests.unit.serverless.aws.lambda_._records import make_record
from tests.unit.serverless.aws.lambda_.ai._agents import (
    AGENT,
    AGENTS_GLOB,
    AI,
    ENGINE,
    HTTP_AI,
    JobsProject,
)
from tests.unit.serverless.aws.lambda_.http._clients import lambda_client
from tests.unit.serverless.aws.lambda_.http._contract_app import write_contract_project

pytestmark = [
    pytest.mark.timeout(60),
    pytest.mark.filterwarnings("ignore:Celery config section is missing"),
]

_TEST = "test"
ProbeFixture = tuple[type[Job[None]], Probe]

_ENDPOINT = {"enabled": True, "auth": "default"}

_A2A = {"base_url": "https://agents.example.com", "expose": [AGENT]}


@pytest.mark.usefixtures("island")
class TestLambdaAiRefusals:
    def test_a_stdio_mcp_server_is_refused_before_discovery(self, stdio_project: Project) -> None:
        adapter = LambdaRuntime()

        with pytest.raises(LambdaUnservedConfigError) as raised:
            adapter.recipe(stdio_project)

        assert raised.value.key == "ai.mcp_servers.x.transport"
        assert "stdio" in str(raised.value)

    def test_a_jobs_function_hosts_agents_without_their_endpoints(
        self, jobs_project: JobsProject, jobs_manifest: str
    ) -> None:
        adapter = LambdaRuntime()

        recipe = adapter.recipe(jobs_project(jobs_manifest, HTTP_AI))

        assert (recipe.agents, recipe.agent_endpoints) == (True, False)
        assert recipe.discovered.agent_specs == (AGENTS_GLOB,)

    @pytest.mark.parametrize(
        ("adapter", "endpoints"),
        [
            pytest.param(LambdaRuntime, False, id="lambda"),
            pytest.param(FastAPIRuntime, True, id="fastapi"),
        ],
    )
    def test_only_fastapi_serves_agent_endpoints(
        self, agent_written: Path, adapter: Callable[[], Any], endpoints: bool
    ) -> None:
        config = write_contract_project(agent_written, agents=(AGENTS_GLOB,), ai=AI)
        project = Project.load(
            config, config_dir=None, environment=_TEST, code_path=None, resolvers=(), caller=_TEST
        )

        recipe = adapter().recipe(project)

        assert (recipe.agents, recipe.agent_endpoints) == (True, endpoints)
        assert recipe.discovered.agent_specs == (AGENTS_GLOB,)

    def test_a_jobs_function_enters_the_agent_host_once_at_init(
        self,
        jobs_project: JobsProject,
        jobs_manifest: str,
        probe: ProbeFixture,
        lifetime: list[str],
    ) -> None:
        adapter = LambdaRuntime()
        application = jobs_project(jobs_manifest, AI).compose(adapter)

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
        self, agent_written: Path, lifetime: list[str]
    ) -> None:
        config = write_contract_project(agent_written, agents=(AGENTS_GLOB,), ai=AI)

        handler = create_app(
            config,
            runtime=LambdaRuntime(),
            environment=_TEST,
            installed=environment_entry_points().with_entries(ENGINE),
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
        jobs_project: JobsProject,
        jobs_manifest: str,
        lifetime: list[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("LOOM_TEST_MCP_TRANSPORT", "stdio")
        server = {"transport": "${oc.env:LOOM_TEST_MCP_TRANSPORT}", "command": "mcp-server"}
        adapter = LambdaRuntime()
        application = jobs_project(jobs_manifest, {**AI, "mcp_servers": {"x": server}}).compose(
            adapter
        )

        with pytest.raises(LambdaUnservedConfigError) as raised:
            adapter.mount(application)

        assert raised.value.key == "ai.mcp_servers.x.transport"
        assert "stdio" in str(raised.value)
        assert lifetime == []

    @pytest.mark.parametrize(
        ("ai", "keys"),
        [
            pytest.param(AI, [], id="unset"),
            pytest.param(
                {**AI, "endpoints": {AGENT: {**_ENDPOINT, "enabled": False}}}, [], id="disabled"
            ),
            pytest.param(
                {**AI, "endpoints": {AGENT: _ENDPOINT, "other": _ENDPOINT}, "a2a": _A2A},
                [f"ai.endpoints.{AGENT}.enabled", "ai.endpoints.other.enabled", "ai.a2a.expose"],
                id="set",
            ),
        ],
    )
    def test_agent_endpoint_keys_are_warned_once_each_at_init(
        self,
        jobs_project: JobsProject,
        jobs_manifest: str,
        probe: ProbeFixture,
        lifetime: list[str],
        caplog: pytest.LogCaptureFixture,
        ai: dict[str, Any],
        keys: list[str],
    ) -> None:
        adapter = LambdaRuntime()
        application = jobs_project(jobs_manifest, ai).compose(adapter)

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
