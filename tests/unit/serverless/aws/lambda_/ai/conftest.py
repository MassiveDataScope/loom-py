"""Projects, discovery and agent-host doubles of the Lambda AI tests."""

from __future__ import annotations

from pathlib import Path
from types import TracebackType
from typing import Any

import pytest
import yaml

from loom.ai.execution import AgentHost
from loom.composition import AppConfig, Project
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.discovery.scanner import PackageScanner
from loom.core.job.job import Job
from tests.helpers.composition import composition_project
from tests.helpers.installed import environment_entry_points
from tests.unit.serverless.aws.lambda_._probe import Probe
from tests.unit.serverless.aws.lambda_._records import WORKER, with_worker
from tests.unit.serverless.aws.lambda_.ai._agents import (
    AGENT,
    AGENT_SPEC,
    AGENTS_GLOB,
    ENGINE,
    STDIO_AI,
    JobsProject,
)

_MISSING_MANIFEST = "tests.unit.serverless.aws.lambda_.ai._no_such_manifest"
_UNDISCOVERABLE_APP = {"name": "lambda-ai", "packages": ["no_such_ai_package"]}


@pytest.fixture
def agent_written(tmp_path: Path) -> Path:
    """The code path with the agent artifact written under ``agents/``."""
    agents = tmp_path / "agents"
    agents.mkdir(exist_ok=True)
    (agents / f"{AGENT}.yaml").write_text(yaml.safe_dump(AGENT_SPEC), encoding="utf-8")
    return tmp_path


@pytest.fixture
def jobs_project(tmp_path: Path) -> JobsProject:
    """A jobs function's project with the packages of *manifest* and the ``ai`` section."""

    def build(manifest: str, ai: dict[str, Any]) -> Project:
        document = with_worker(
            {
                "app": {"name": "lambda-ai", "packages": [manifest], "agents": [AGENTS_GLOB]},
                "ai": ai,
            }
        )
        return composition_project(
            ConfigContext.from_dict(document),
            app=AppConfig(
                name="lambda-ai", entry=WORKER, packages=[manifest], agents=[AGENTS_GLOB]
            ),
            code_path=tmp_path,
            config_root=tmp_path,
            installed=environment_entry_points().with_entries(ENGINE),
        )

    return build


@pytest.fixture(params=["http", "jobs"], ids=["http", "jobs"])
def stdio_project(request: pytest.FixtureRequest, jobs_project: JobsProject) -> Project:
    """A function of each kind whose ``ai`` section speaks to an MCP server over stdio."""
    if request.param == "http":
        return composition_project(
            ConfigContext.from_dict({"app": _UNDISCOVERABLE_APP, "ai": STDIO_AI})
        )
    return jobs_project(_MISSING_MANIFEST, STDIO_AI)


@pytest.fixture
def jobs_manifest(
    probe: tuple[type[Job[None]], Probe], monkeypatch: pytest.MonkeyPatch, agent_written: Path
) -> str:
    """Supply the probe job and an agent artifact to package discovery."""
    del agent_written
    monkeypatch.setattr(
        PackageScanner,
        "discover",
        lambda self, **kwargs: AppComponents(
            models=(), use_cases=(), jobs=(probe[0],), agent_specs=(AGENTS_GLOB,)
        ),
    )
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
