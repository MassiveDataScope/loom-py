"""Routes a developer declares public: declared now, served without credentials later."""

from __future__ import annotations

from fastapi.testclient import TestClient

from loom.http.fastapi.app import create_app
from tests.helpers.authenticators import RefusingAuthenticator
from tests.helpers.composition import ProjectFactory


class TestPublicRoutes:
    def test_a_declared_public_route_is_still_authenticated(
        self, fixture_project: ProjectFactory
    ) -> None:
        path = fixture_project(rest={"auth": {"custom": True}}, public=True)
        client = TestClient(
            create_app(path, authenticator=RefusingAuthenticator(), environment="test")
        )

        assert client.get("/ping/").status_code == 401
