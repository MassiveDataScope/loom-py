"""Start-up gates the agent surfaces inherit from the SQL one (§4).

Drives :func:`loom.http.fastapi.app.create_app` over a temporary project whose
``ai:`` section exposes one agent, mirroring
``tests/unit/http/fastapi/_sql/test_sql_endpoint_auth_gate.py``. The engine entry point is
faked in-process: no provider SDK, no network, no credential.

An agent in ``ai.a2a.expose`` is announced to the internet with a card naming
its bearer scheme. Without a validated ``aud`` any token signed by the same
key, including one minted for a sibling service, drives every capability the
agent holds, as that caller; so the A2A exposure alone must fire the gate,
which is why that case switches the HTTP surface off.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pytest

from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from tests.helpers.agent_entry_points import AiProjectWriter, JwtRestSection

_AGENT = "minimal-agent"
_AUDIENCE = "loom-api"

_A2A_SECTION: dict[str, Any] = {
    "base_url": "https://agents.example.com",
    "expose": [_AGENT],
}

_EXPOSURES = pytest.mark.parametrize(
    "exposure",
    [
        pytest.param({"endpoints": {_AGENT: {"enabled": True, "auth": "identity"}}}, id="http"),
        pytest.param(
            {"endpoints": {_AGENT: {"enabled": False, "auth": "identity"}}, "a2a": _A2A_SECTION},
            id="a2a-only",
        ),
    ],
)


class TestTheAgentJwtAudienceGate:
    """An agent surface must not boot where the SQL surface already refuses (§4)."""

    @_EXPOSURES
    def test_fails_to_start_when_the_jwt_does_not_validate_audience(
        self, ai_project: AiProjectWriter, jwt_rest: JwtRestSection, exposure: Mapping[str, Any]
    ) -> None:
        """Without ``aud`` a token minted for a sibling service drives every capability."""
        config_path = ai_project({_AGENT: {}}, rest=jwt_rest(), **exposure)

        with pytest.raises(ConfigError, match="audience"):
            create_app(config_path)

    @_EXPOSURES
    def test_names_the_agent_when_the_jwt_does_not_validate_audience(
        self, ai_project: AiProjectWriter, jwt_rest: JwtRestSection, exposure: Mapping[str, Any]
    ) -> None:
        """The operator is told which agent is exposed, not which connection."""
        config_path = ai_project({_AGENT: {}}, rest=jwt_rest(), **exposure)

        with pytest.raises(ConfigError) as failure:
            create_app(config_path)

        assert _AGENT in str(failure.value)

    @_EXPOSURES
    def test_starts_when_the_jwt_validates_audience(
        self, ai_project: AiProjectWriter, jwt_rest: JwtRestSection, exposure: Mapping[str, Any]
    ) -> None:
        """A validated ``aud`` is all the gate asks for."""
        config_path = ai_project({_AGENT: {}}, rest=jwt_rest(audience=_AUDIENCE), **exposure)

        assert create_app(config_path) is not None

    def test_starts_without_audience_when_the_published_agent_is_anonymous(
        self, ai_project: AiProjectWriter, jwt_rest: JwtRestSection
    ) -> None:
        """An agent that verifies no caller has no ``aud`` to validate."""
        config_path = ai_project(
            {_AGENT: {}},
            rest=jwt_rest(),
            endpoints={_AGENT: {"enabled": True, "auth": "identity", "allow_anonymous": True}},
            a2a=_A2A_SECTION,
        )

        assert create_app(config_path) is not None
