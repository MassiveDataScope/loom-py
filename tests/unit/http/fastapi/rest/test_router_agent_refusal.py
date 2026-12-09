"""How the router answers an agent run refused inside a use case."""

from __future__ import annotations

from http import HTTPStatus

import pytest

from loom.ai.errors import AgentRunErrorCode
from loom.core.identity import ANONYMOUS, Identity
from loom.testing import make
from tests.helpers.compiled_routes import MountedApp
from tests.unit.http.doubles import AsgiClient
from tests.unit.http.fastapi.rest.doubles import RefusedRunInterface

ANA = make(Identity, subject="ana", mechanism="test")


class TestAnAgentRunRefusal:
    @pytest.mark.parametrize(
        ("caller", "status"),
        [
            pytest.param(ANONYMOUS, HTTPStatus.UNAUTHORIZED, id="anonymous"),
            pytest.param(ANA, HTTPStatus.FORBIDDEN, id="authenticated"),
        ],
    )
    async def test_answers_the_caller_denial(
        self,
        mounted_app: MountedApp,
        refused_run_interface: RefusedRunInterface,
        asgi_client: AsgiClient,
        caller: Identity,
        status: HTTPStatus,
    ) -> None:
        app = mounted_app(refused_run_interface(AgentRunErrorCode.UNAUTHORIZED), identity=caller)

        async with asgi_client(app) as client:
            response = await client.get("/runs/")

        assert (response.status_code, "triage" in response.text) == (status, False)

    @pytest.mark.parametrize(
        "code",
        [AgentRunErrorCode.RUN_TIMEOUT, AgentRunErrorCode.MCP_GRANT_UNKNOWN],
        ids=["timeout", "grant-unknown"],
    )
    async def test_leaves_any_other_run_failure_a_500(
        self,
        mounted_app: MountedApp,
        refused_run_interface: RefusedRunInterface,
        asgi_client: AsgiClient,
        code: AgentRunErrorCode,
    ) -> None:
        app = mounted_app(refused_run_interface(code), identity=ANONYMOUS)

        async with asgi_client(app) as client:
            response = await client.get("/runs/")

        assert response.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
