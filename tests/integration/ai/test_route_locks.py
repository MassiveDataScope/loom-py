"""Every route a full ``create_app`` serves, walked without credentials, in each runtime.

The application authenticates and mounts every surface loom owns: REST,
agents, A2A, SQL, health, metrics and documentation. Only the routes declared
public answer a caller without credentials; every other one answers ``401``.
"""

from __future__ import annotations

import re
from contextlib import closing
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from starlette.routing import Route

from loom.composition import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import LambdaTestClient
from tests.helpers.agent_entry_points import AiProjectWriter, JwtRestSection
from tests.helpers.agents import AGENT
from tests.helpers.sql import DEFAULT_URL, READER_ROLE

_PATH_PARAMETER = re.compile(r"\{[^}]+\}")

_SERVED = {
    "endpoints": {AGENT: {"enabled": True, "auth": "identity"}},
    "a2a": {"base_url": "https://agents.example.com", "expose": [AGENT]},
}

_SQL = {
    "connections": {
        "analytics": {
            "backend": "clickhouse",
            "url": DEFAULT_URL,
            "default_role": READER_ROLE,
            "sql_endpoint": {"enabled": True, "auth": "identity"},
        }
    }
}

_METRICS = {"log": {"enabled": False}, "prometheus": {"enabled": True}}

_FASTAPI_PUBLIC = {
    ("GET", f"/a2a/{AGENT}/.well-known/agent-card.json"),
    ("GET", "/docs"),
    ("GET", "/docs/oauth2-redirect"),
    ("GET", "/health"),
    ("GET", "/metrics"),
    ("GET", "/metrics/"),
    ("GET", "/openapi.json"),
    ("GET", "/redoc"),
    ("HEAD", "/docs"),
    ("HEAD", "/docs/oauth2-redirect"),
    ("HEAD", "/openapi.json"),
    ("HEAD", "/redoc"),
}
"""The requests a FastAPI application answers without credentials: only open surfaces."""


@pytest.fixture
def full_project(ai_project: AiProjectWriter, jwt_rest: JwtRestSection) -> str:
    """An authenticating project serving every surface loom owns, each at its default."""
    return ai_project(
        {AGENT: {}},
        rest=jwt_rest(audience="loom-tests"),
        sql=_SQL,
        observability=_METRICS,
        **_SERVED,
    )


class TestEveryRouteLock:
    def test_a_fastapi_application_opens_only_its_public_surfaces(self, full_project: str) -> None:
        """The lifespan is not entered, so nothing connects to the SQL backend: the walk only
        reads which routes answer before the lock."""
        app = create_app(
            full_project,
            runtime=FastAPIRuntime(metrics_registry=CollectorRegistry()),
            environment="test",
        )

        client = TestClient(app)
        answers = {request: client.request(*request).status_code for request in _walk(app)}
        opened = {request for request, status in answers.items() if status != 401}

        assert opened == _FASTAPI_PUBLIC

    def test_a_lambda_application_opens_only_unserved_paths(
        self, ai_project: AiProjectWriter, jwt_rest: JwtRestSection
    ) -> None:
        """Lambda serves the REST routes only, each locked; the surfaces it does not mount
        answer ``404`` whoever asks."""
        config_path = ai_project({AGENT: {}}, rest=jwt_rest(audience="loom-tests"), **_SERVED)
        requests = _walk(create_app(config_path, runtime=FastAPIRuntime(), environment="test"))

        with (
            closing(create_app(config_path, runtime=LambdaRuntime(), environment="test")) as app,
            LambdaTestClient(app) as client,
        ):
            answers = {request: client.request(*request).status_code for request in requests}
        opened = {status for status in answers.values() if status != 401}

        assert (answers[("GET", "/ping/")], opened) == (401, {404})


def _walk(app: FastAPI) -> list[tuple[str, str]]:
    """Every method of every route of *app*, each path parameter replaced by the agent name."""
    served: dict[str, Any] = {}
    for route in app.routes:
        if isinstance(route, Route):
            served[route.path] = route.methods or {"GET"}
    return sorted(
        (method, _PATH_PARAMETER.sub(AGENT, path))
        for path, methods in served.items()
        for method in methods
    )
