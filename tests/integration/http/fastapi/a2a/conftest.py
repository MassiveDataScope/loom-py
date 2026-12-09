"""The A2A surface behind the real authentication middleware and one header-named caller."""

from __future__ import annotations

import functools
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Unpack

import pytest
import yaml
from starlette.middleware import Middleware

from loom.ai.config import A2AConfig, AiConfig
from loom.core.model.redaction import Dsn
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from tests.helpers.agent_apps import (
    A2A_BASE_URL,
    A2ASurface,
    AgentAppFactory,
    AgentConfigFactory,
    AgentConfigFields,
    AgentSurface,
    AuthenticationExcluding,
)
from tests.helpers.agent_entry_points import ENGINE_NAME, AiProjectWriter
from tests.helpers.agents import AGENT
from tests.helpers.authenticators import ROLES_HEADER, SUBJECT_HEADER, HeaderAuthenticator
from tests.helpers.composition import ProjectFactory


@pytest.fixture
def agent_config(agent_config: AgentConfigFactory) -> AgentConfigFactory:
    """The ``ai:`` section of a served host, publishing the one agent over A2A."""

    def build(**fields: Unpack[AgentConfigFields]) -> AiConfig:
        defaults: AgentConfigFields = {
            "a2a": A2AConfig(base_url=Dsn(A2A_BASE_URL), expose=(AGENT,))
        }
        return agent_config(**(defaults | fields))

    return build


@pytest.fixture
def agent_surfaces() -> Sequence[AgentSurface]:
    """The surfaces a served app mounts: the A2A surface alone."""
    return (A2ASurface(),)


@pytest.fixture
def authentication_excluding() -> AuthenticationExcluding:
    """Build the authentication middleware over :class:`HeaderAuthenticator`."""

    def build(*excluded: str) -> Sequence[Middleware]:
        return (
            Middleware(
                AuthenticationMiddleware,
                authenticator=HeaderAuthenticator(),
                exclude_paths=excluded,
            ),
        )

    return build


@pytest.fixture
def agent_middleware(authentication_excluding: AuthenticationExcluding) -> Sequence[Middleware]:
    """The middleware a served app runs: authentication excluding nothing."""
    return authentication_excluding()


@pytest.fixture
def agent_authenticator() -> Authenticator | None:
    """The authenticator a served app hands its surfaces."""
    return HeaderAuthenticator()


@pytest.fixture
def caller_headers() -> Mapping[str, str]:
    """The headers naming the caller :class:`HeaderAuthenticator` verifies."""
    return {SUBJECT_HEADER: "a2a-caller", ROLES_HEADER: "analyst"}


@pytest.fixture
def anonymous_app(agent_app: AgentAppFactory) -> AgentAppFactory:
    """Serve apps with no authentication mounted and no authenticator configured."""
    return functools.partial(agent_app, middleware=(), authenticator=None)


@pytest.fixture
def ai_project(fixture_project: ProjectFactory, fake_engine: None) -> AiProjectWriter:
    """Write projects served by the in-process engine, each agent spec under ``ai/agents``."""
    del fake_engine

    def write(agents: Mapping[str, Mapping[str, Any]], **ai: Any) -> str:
        ai_section = {
            "engine": ENGINE_NAME,
            "specs": ["ai/agents/*/agent.yaml"],
            "models": {"default": {"provider": "fake", "model": "fake-model"}},
            **ai,
        }
        config_path = fixture_project(sections={"ai": ai_section})
        for name, spec in agents.items():
            spec_path = Path(config_path).parent / "ai" / "agents" / name / "agent.yaml"
            spec_path.parent.mkdir(parents=True)
            spec_path.write_text(yaml.safe_dump(dict(spec)), encoding="utf-8")
        return config_path

    return write
