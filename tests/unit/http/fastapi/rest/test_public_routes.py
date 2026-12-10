"""Routes a developer declares public: declared now, served without credentials later."""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.app import create_app
from tests.helpers.authenticators import RefusingAuthenticator
from tests.helpers.composition import ProjectFactory


class OpenPing(UseCase[Any, str]):
    async def execute(self) -> str:
        return "pong"


_OPEN_INTERFACE = {
    "prefix": "/open",
    "routes": [
        {"use_case": f"{__name__}:OpenPing", "method": "GET", "path": "/", "public": True},
    ],
}


class TestPublicRoutes:
    def test_a_declared_public_route_still_answers_401_without_a_token(
        self, fixture_project: ProjectFactory
    ) -> None:
        path = fixture_project(
            rest={"auth": {"custom": True}, "interfaces": {"open": _OPEN_INTERFACE}}
        )
        client = TestClient(
            create_app(path, authenticator=RefusingAuthenticator(), environment="test")
        )

        assert client.get("/open/").status_code == 401
