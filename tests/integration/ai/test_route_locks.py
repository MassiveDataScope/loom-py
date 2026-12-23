"""Every route a full ``create_app`` serves, walked without credentials, in each runtime.

The application authenticates and mounts every surface loom owns: REST,
agents, A2A, SQL, health, metrics and documentation. Only the routes declared
public answer a caller without credentials; every other one answers ``401``.
"""

from __future__ import annotations

from contextlib import closing

import pytest
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

from loom.composition import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import LambdaTestClient
from tests.helpers.agent_entry_points import AiProjectWriter, JwtRestSection
from tests.helpers.agents import AGENT
from tests.helpers.openapi import AppSurface
from tests.helpers.sql import DEFAULT_URL, READER_ROLE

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


@pytest.fixture
def locked_client(ai_project: AiProjectWriter, jwt_rest: JwtRestSection) -> TestClient:
    """A client of :func:`full_project` with documentation, health and metrics locked too."""
    config_path = ai_project(
        {AGENT: {}},
        rest={**jwt_rest(audience="loom-tests"), "docs_public": False, "health_public": False},
        sql=_SQL,
        observability={**_METRICS, "prometheus": {"enabled": True, "public": False}},
        **_SERVED,
    )
    app = create_app(
        config_path,
        runtime=FastAPIRuntime(metrics_registry=CollectorRegistry()),
        environment="test",
    )
    return TestClient(app)


class TestEveryRouteLock:
    @pytest.mark.parametrize(
        ("method", "path"),
        [
            pytest.param("GET", "/ping/", id="rest"),
            pytest.param("GET", "/docs", id="documentation"),
            pytest.param("GET", "/metrics", id="metrics"),
            pytest.param("GET", "/health", id="health"),
            pytest.param("POST", "/sql/analytics", id="sql"),
            pytest.param("POST", f"/agents/{AGENT}/run", id="agent"),
            pytest.param("POST", f"/a2a/{AGENT}", id="a2a"),
        ],
    )
    def test_every_locked_surface_refuses_with_the_same_bytes(
        self, method: str, path: str, locked_client: TestClient
    ) -> None:
        """Every surface answers one 401: status, challenge and the standard body with its trace."""
        reply = locked_client.request(method, path, headers={"x-request-id": "t-1"})

        assert (reply.status_code, reply.headers["www-authenticate"], reply.content) == (
            401,
            "Bearer",
            b'{"detail":{"trace_id":"t-1","code":"unauthenticated",'
            b'"message":"Authentication required: missing or invalid credentials."}}',
        )

    def test_a_fastapi_application_opens_only_its_public_surfaces(self, full_project: str) -> None:
        """The lifespan is not entered, so nothing connects to the SQL backend: the walk only
        reads which routes answer before the lock."""
        app = create_app(
            full_project,
            runtime=FastAPIRuntime(metrics_registry=CollectorRegistry()),
            environment="test",
        )

        opened = AppSurface(app).opened(TestClient(app), AGENT)

        assert opened.keys() == _FASTAPI_PUBLIC

    def test_a_lambda_application_opens_only_unserved_paths(
        self, ai_project: AiProjectWriter, jwt_rest: JwtRestSection
    ) -> None:
        """Lambda serves the REST routes only, each locked; the surfaces it does not mount
        answer ``404`` whoever asks."""
        config_path = ai_project({AGENT: {}}, rest=jwt_rest(audience="loom-tests"), **_SERVED)
        surface = AppSurface(create_app(config_path, runtime=FastAPIRuntime(), environment="test"))

        with (
            closing(create_app(config_path, runtime=LambdaRuntime(), environment="test")) as app,
            LambdaTestClient(app) as client,
        ):
            opened = surface.opened(client, AGENT)

        assert (("GET", "/ping/") in opened, set(opened.values())) == (False, {404})
