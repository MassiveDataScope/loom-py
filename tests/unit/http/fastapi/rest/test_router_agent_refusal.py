"""How the router answers an agent run refused inside a use case."""

from __future__ import annotations

from http import HTTPStatus
from typing import Any

import pytest

from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.core.identity import ANONYMOUS, Identity
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.compiled_routes import MountedApp
from tests.unit.http.doubles import AsgiClient

ANA = make(Identity, subject="ana", mechanism="test")


class RefusedRunUseCase(UseCase[Any, None]):
    """Fails as the agent run it delegates to failed."""

    code: AgentRunErrorCode = AgentRunErrorCode.UNAUTHORIZED

    async def execute(self) -> None:
        raise AgentRunError(self.code, "agent 'triage' requires an authenticated caller")


class RefusedRunInterface(RestInterface[str]):
    prefix = "/runs"
    routes = (make(RestRoute, use_case=RefusedRunUseCase, method="GET", path="/"),)


class TestAnAgentRunRefusal:
    @pytest.mark.parametrize(
        ("caller", "status"),
        [
            pytest.param(ANONYMOUS, HTTPStatus.UNAUTHORIZED, id="anonymous"),
            pytest.param(ANA, HTTPStatus.FORBIDDEN, id="authenticated"),
        ],
    )
    async def test_answers_the_caller_denial(
        self, mounted_app: MountedApp, caller: Identity, status: HTTPStatus, asgi_client: AsgiClient
    ) -> None:
        async with asgi_client(mounted_app(RefusedRunInterface, identity=caller)) as client:
            response = await client.get("/runs/")

        assert response.status_code == status
        assert "triage" not in response.text

    @pytest.mark.parametrize(
        "code", [AgentRunErrorCode.RUN_TIMEOUT, AgentRunErrorCode.MCP_GRANT_UNKNOWN]
    )
    async def test_leaves_any_other_run_failure_a_500(
        self,
        mounted_app: MountedApp,
        monkeypatch: pytest.MonkeyPatch,
        code: AgentRunErrorCode,
        asgi_client: AsgiClient,
    ) -> None:
        monkeypatch.setattr(RefusedRunUseCase, "code", code)

        async with asgi_client(mounted_app(RefusedRunInterface, identity=ANONYMOUS)) as client:
            response = await client.get("/runs/")

        assert response.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
