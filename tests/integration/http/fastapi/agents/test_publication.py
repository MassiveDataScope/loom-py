"""What the agent surfaces ``create_app`` publishes demand of its authentication."""

from __future__ import annotations

from typing import Any

import pytest

from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from tests.helpers.agent_entry_points import AiProjectWriter
from tests.helpers.agents import AGENT

_A2A_EXPOSURE: dict[str, Any] = {"base_url": "https://agents.example.com", "expose": [AGENT]}


class TestAgentSurfaceAudience:
    """An agent whose callers are verified by a JWT needs a validated ``aud``."""

    @pytest.mark.parametrize(
        "surface",
        [
            {"endpoints": {AGENT: {"enabled": True, "auth": "jwt"}}},
            {"a2a": _A2A_EXPOSURE},
        ],
        ids=["http", "a2a"],
    )
    def test_a_verified_agent_without_audience_is_refused(
        self,
        surface: dict[str, Any],
        ai_project: AiProjectWriter,
        audienceless_jwt: dict[str, Any],
    ) -> None:
        config_path = ai_project({AGENT: {}}, rest={"auth": {"jwt": audienceless_jwt}}, **surface)

        with pytest.raises(ConfigError, match=r"Agent 'analyst'.*audience"):
            create_app(config_path)


class TestAgentSurfaceExclusions:
    """The agent surfaces mount after every surface opened its public paths."""

    @pytest.mark.parametrize(
        "docs_url", ["/a2a/docs", "/agents/docs"], ids=["a2a-prefix", "agents-prefix"]
    )
    def test_a_documentation_path_under_an_agent_prefix_is_refused(
        self, docs_url: str, ai_project: AiProjectWriter, verifying_jwt: dict[str, Any]
    ) -> None:
        config_path = ai_project(
            {AGENT: {}},
            rest={"docs_url": docs_url, "auth": {"jwt": verifying_jwt}},
            a2a=_A2A_EXPOSURE,
        )

        with pytest.raises(AgentCompilationError, match=f"invocation paths: {docs_url}$") as raised:
            create_app(config_path)

        assert raised.value.issues[0].code is AgentErrorCode.AUTH_EXCLUSION_OVERLAPS_AGENTS
