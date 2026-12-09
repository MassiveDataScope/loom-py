"""What the agent surfaces demand of the authentication they are published behind."""

from __future__ import annotations

from typing import Any, cast

import pytest
from fastapi import FastAPI

from loom.ai.config import A2AConfig, AgentEndpointConfig, AiConfig
from loom.composition import AiWiring
from loom.core.config.errors import ConfigError
from loom.core.model.redaction import Dsn
from loom.core.observability.observability import Observability
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.fastapi.agents.publication import _bind_agent_surfaces
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.testing import make
from tests.unit.http.doubles import SecretFile


class TestAgentSurfaceAudience:
    """An agent whose callers are verified by a JWT needs a validated ``aud``."""

    @pytest.mark.parametrize(
        "ai_config",
        [
            AiConfig(
                engine="fake",
                specs=(),
                models={},
                endpoints={"analyst": AgentEndpointConfig(enabled=True, auth="jwt")},
            ),
            AiConfig(
                engine="fake",
                specs=(),
                models={},
                a2a=A2AConfig(base_url=Dsn("https://agents.acme.test"), expose=("analyst",)),
            ),
        ],
        ids=["http", "a2a"],
    )
    def test_a_verified_agent_without_audience_is_refused(
        self, ai_config: AiConfig, secret_file: SecretFile
    ) -> None:
        jwt_config = JwtAuthConfig(secret_path=secret_file("k" * 32), algorithms=("HS256",))
        auth = make(ResolvedAuth, authenticator=JwtAuthenticator(jwt_config), jwt_config=jwt_config)
        wiring = AiWiring(config=ai_config, agent_host=cast(Any, object()))

        with pytest.raises(ConfigError, match=r"Agent 'analyst'.*audience"):
            _bind_agent_surfaces(FastAPI(), wiring, auth, Observability.noop())
