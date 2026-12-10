"""Fixtures shared by the SQL endpoint tests."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Iterator, Mapping
from types import MappingProxyType
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.core.stores.sql.abc import SqlColumn
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig, SqlEndpointConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.http.auth.abc import Authenticator
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.exclusions import AuthExclusions
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.sql.exposure import SqlExposure
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE
from tests.helpers.asgi import FixedIdentityMiddleware
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.sql import (
    DEFAULT_ROLES,
    DEFAULT_URL,
    READER_ROLE,
    FakeSqlExecutor,
    make_query_result,
    make_sql_config,
)
from tests.unit.http.doubles import ROLES_CLAIM, HmacConfig, JwtSection
from tests.unit.http.fastapi.sql.doubles import (
    EXTERNAL_ENDPOINT,
    NO_OBSERVABILITY,
    ROLELESS,
    SELECT_ONE,
    SQL_PATH,
    AuthenticatedClient,
    ExternalClient,
    PostedResult,
    PostSql,
    RolelessMechanism,
    RolesApp,
    RolesClient,
    SqlApp,
    SqlSection,
    TraceChangingHandler,
)


@pytest.fixture
def executor() -> FakeSqlExecutor:
    """A SQL executor answering every query with the default result."""
    return FakeSqlExecutor()


@pytest.fixture
def sql_app() -> SqlApp:
    def mount(
        config: SqlConfig,
        executors: Mapping[str, FakeSqlExecutor] = MappingProxyType({}),
        *,
        authenticator: Authenticator | None = None,
        excluded: tuple[str, ...] = (),
        observability: Observability = NO_OBSERVABILITY,
    ) -> FastAPI:
        app = FastAPI()
        auth = make(
            ResolvedAuth,
            authenticator=authenticator,
            exclusions=AuthExclusions(excluded),
            jwt_config=None,
        )
        SqlExposure(config, auth).mount_on(
            app, SqlQueryService(executors=dict(executors), config=config), observability
        )
        return app

    return mount


@pytest.fixture
def external_client(sql_app: SqlApp) -> ExternalClient:
    def client(executor: FakeSqlExecutor, **connection: Any) -> TestClient:
        config = make_sql_config(
            analytics=make(
                SqlConnectionConfig,
                **{
                    "allowed_roles": (),
                    "default_role": READER_ROLE,
                    "sql_endpoint": EXTERNAL_ENDPOINT,
                    **connection,
                },
            )
        )
        return TestClient(sql_app(config, {"analytics": executor}), raise_server_exceptions=False)

    return client


@pytest.fixture
def posted_result(external_client: ExternalClient) -> PostedResult:
    def post(value: Any, column_type: str = "Dynamic") -> httpx.Response:
        result = make_query_result(
            columns=(make(SqlColumn, name="v", type=column_type),), rows=((value,),), row_count=1
        )
        client = external_client(FakeSqlExecutor(result=result))
        return client.post(SQL_PATH, json={"sql": "SELECT v"})

    return post


@pytest.fixture
def roles_app(sql_app: SqlApp) -> RolesApp:
    def build(
        executor: FakeSqlExecutor,
        *,
        observability: Observability = NO_OBSERVABILITY,
        **connection: Any,
    ) -> FastAPI:
        settings: dict[str, Any] = {
            "allowed_roles": DEFAULT_ROLES,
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
        observability: Observability = NO_OBSERVABILITY,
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
def jwt_authenticator(hmac_config: HmacConfig) -> JwtAuthenticator:
    """A JWT mechanism verifying the test's tokens for its audience, roles in their claim."""
    return JwtAuthenticator(hmac_config(audience=TEST_AUDIENCE, roles_claim=ROLES_CLAIM))


@pytest.fixture(params=["jwt_without_roles_claim", "custom_mechanism_without_roles"])
def roleless_mechanism(
    request: pytest.FixtureRequest, jwt_section: JwtSection
) -> RolelessMechanism:
    """Each mechanism, from YAML or from code, that binds no role to the caller."""
    mechanisms = {
        "jwt_without_roles_claim": RolelessMechanism(
            {"jwt": jwt_section()}, None, "the 'jwt' authentication mechanism provides none"
        ),
        "custom_mechanism_without_roles": RolelessMechanism(
            {"custom": True},
            ROLELESS,
            "the 'accepting' authentication mechanism provides none",
        ),
    }
    return mechanisms[request.param]


@pytest.fixture
def sql_section() -> SqlSection:
    def section(endpoint: dict[str, Any], **overrides: Any) -> dict[str, Any]:
        connection = {
            "backend": "clickhouse",
            "url": DEFAULT_URL,
            "allowed_roles": [],
            "default_role": READER_ROLE,
            "sql_endpoint": endpoint,
            **overrides,
        }
        return {"connections": {"analytics": connection}}

    return section


@pytest.fixture
def post_sql() -> PostSql:
    def post(client: TestClient, **body: Any) -> httpx.Response:
        return client.post(SQL_PATH, json={**SELECT_ONE, **body})

    return post


@pytest.fixture
def trace_changing_handler() -> Iterator[None]:
    """A handler on ``loom.http`` that changes the trace id of every record it sees."""
    handler = TraceChangingHandler()
    logger = logging.getLogger("loom.http")
    logger.addHandler(handler)
    yield
    logger.removeHandler(handler)


@pytest.fixture
def chunked_body() -> AsyncIterator[bytes]:
    """A request body of three 10-byte chunks with no declared length."""

    async def chunks() -> AsyncIterator[bytes]:
        for _ in range(3):
            yield b"x" * 10

    return chunks()
