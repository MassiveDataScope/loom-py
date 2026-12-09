"""Fixtures shared by the SQL endpoint tests."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.core.stores.sql.abc import SqlQueryResult
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig, SqlEndpointConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.sql.endpoints import mount_sql_endpoints
from loom.testing import make
from tests.helpers.asgi import FixedIdentityMiddleware
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.sql import FakeSqlExecutor, make_external_connection, make_sql_config
from tests.unit.http.doubles import JWT_AUDIENCE, SecretFile
from tests.unit.http.fastapi.sql.doubles import (
    ROLE_A,
    ROLE_B,
    ROLES_CLAIM,
    AuthenticatedClient,
    ExternalClient,
    PostedResult,
    RolesApp,
    RolesClient,
    SqlApp,
)


@pytest.fixture
def executor() -> FakeSqlExecutor:
    """A SQL executor answering every query with the default result."""
    return FakeSqlExecutor()


@pytest.fixture
def sql_app() -> SqlApp:
    def mount(
        config: SqlConfig,
        executors: Mapping[str, FakeSqlExecutor] = {},
        *,
        authenticator: Authenticator | None = None,
        observability: Observability | None = None,
    ) -> FastAPI:
        app = FastAPI()
        mount_sql_endpoints(
            app,
            service=SqlQueryService(executors=dict(executors), config=config),
            config=config,
            authenticator=authenticator,
            observability=observability,
        )
        return app

    return mount


@pytest.fixture
def external_client(sql_app: SqlApp) -> ExternalClient:
    def client(executor: FakeSqlExecutor, **connection: Any) -> TestClient:
        config = make_sql_config(analytics=make_external_connection(**connection))
        return TestClient(sql_app(config, {"analytics": executor}), raise_server_exceptions=False)

    return client


@pytest.fixture
def posted_result(external_client: ExternalClient) -> PostedResult:
    def post(result: SqlQueryResult) -> httpx.Response:
        client = external_client(FakeSqlExecutor(result=result))
        return client.post("/sql/analytics", json={"sql": "SELECT v"})

    return post


@pytest.fixture
def roles_app(sql_app: SqlApp) -> RolesApp:
    def build(
        executor: FakeSqlExecutor,
        *,
        observability: Observability | None = None,
        **connection: Any,
    ) -> FastAPI:
        settings: dict[str, Any] = {
            "allowed_roles": (ROLE_A, ROLE_B),
            "sql_endpoint": make(SqlEndpointConfig, enabled=True, auth="identity"),
            **connection,
        }
        config = make(SqlConfig, connections={"analytics": make(SqlConnectionConfig, **settings)})
        return sql_app(
            config,
            {"analytics": executor},
            authenticator=HeaderAuthenticator(),
            observability=observability,
        )

    return build


@pytest.fixture
def roles_client(roles_app: RolesApp) -> RolesClient:
    def client(
        executor: FakeSqlExecutor,
        *,
        identity: Identity,
        observability: Observability | None = None,
        **connection: Any,
    ) -> TestClient:
        app = roles_app(executor, observability=observability, **connection)
        app.add_middleware(FixedIdentityMiddleware, identity=identity)
        return TestClient(app, raise_server_exceptions=False)

    return client


@pytest.fixture
def authenticated_client(roles_app: RolesApp) -> AuthenticatedClient:
    def client(executor: FakeSqlExecutor, authenticator: Authenticator) -> TestClient:
        app = roles_app(executor)
        app.add_middleware(AuthenticationMiddleware, authenticator=authenticator)
        return TestClient(app, raise_server_exceptions=False)

    return client


@pytest.fixture
def jwt_authenticator(secret_file: SecretFile) -> JwtAuthenticator:
    """A JWT mechanism verifying HS256 tokens for the HTTP tests' audience, roles in their claim."""
    config = JwtAuthConfig(
        secret_path=secret_file(),
        algorithms=("HS256",),
        audience=JWT_AUDIENCE,
        roles_claim=ROLES_CLAIM,
    )
    return JwtAuthenticator(config)
