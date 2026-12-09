"""Fixtures shared by the HTTP unit tests."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from loom.http.auth.abc import Authenticator
from loom.rest.fastapi.auto import create_app
from tests.helpers.composition import ProjectFactory, fixture_project
from tests.unit.http.doubles import CorsClient

__all__ = ["fixture_project"]


@pytest.fixture
def cors_client(fixture_project: ProjectFactory) -> CorsClient:
    def client(
        cors: dict[str, Any] | None = None, authenticator: Authenticator | None = None
    ) -> TestClient:
        rest: dict[str, Any] = {}
        if cors is not None:
            rest["cors"] = cors
        if authenticator is not None:
            rest["auth"] = {"custom": True}
        path = fixture_project(rest=rest, route_path="")
        return TestClient(create_app(path, authenticator=authenticator, environment="test"))

    return client
