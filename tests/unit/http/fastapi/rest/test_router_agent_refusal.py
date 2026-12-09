"""How the router answers an agent run refused inside a use case."""

from __future__ import annotations

from http import HTTPStatus
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.core.identity import ANONYMOUS, Identity
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.compiled_routes import MountedApp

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
    async def _get(self, app: FastAPI) -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            return await client.get("/runs/")

    @pytest.mark.parametrize(
        ("caller", "status"),
        [
            pytest.param(ANONYMOUS, HTTPStatus.UNAUTHORIZED, id="anonymous"),
            pytest.param(ANA, HTTPStatus.FORBIDDEN, id="authenticated"),
        ],
    )
    async def test_answers_the_caller_denial(
        self, mounted_app: MountedApp, caller: Identity, status: HTTPStatus
    ) -> None:
        app = mounted_app(RefusedRunInterface, identity=caller)
        response = await self._get(app)

        assert response.status_code == status
        assert "triage" not in response.text

    @pytest.mark.parametrize(
        "code", [AgentRunErrorCode.RUN_TIMEOUT, AgentRunErrorCode.MCP_GRANT_UNKNOWN]
    )
    async def test_leaves_any_other_run_failure_a_500(
        self, mounted_app: MountedApp, monkeypatch: pytest.MonkeyPatch, code: AgentRunErrorCode
    ) -> None:
        monkeypatch.setattr(RefusedRunUseCase, "code", code)

        app = mounted_app(RefusedRunInterface, identity=ANONYMOUS)

        assert (await self._get(app)).status_code == HTTPStatus.INTERNAL_SERVER_ERROR
