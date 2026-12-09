"""Fixtures shared by the HTTP authentication tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.identity import current_identity
from loom.core.model.redaction import Secret
from loom.core.tracing import active_trace_id
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import JwtAuthConfig, JwtIssuerConfig
from loom.http.auth.middleware import AuthenticationMiddleware, JwtAuthMiddleware
from loom.testing import make
from tests.helpers.asgi import AsgiRecorder, http_scope, ok_app
from tests.helpers.authenticators import SUBJECT_HEADER, RefusingAuthenticator
from tests.unit.http.auth.doubles import (
    AUDIENCE,
    GUARDED_PATH,
    ISSUER,
    KID,
    OPEN_PATH,
    ROLES_CLAIM,
    TRACE_ID,
    GuardedApp,
    GuardedCall,
    GuardedGet,
    HmacConfig,
    IssuerConfig,
    JwtGet,
)
from tests.unit.http.doubles import AsgiClient, SecretFile


@pytest.fixture
def middleware() -> AuthenticationMiddleware:
    """The authentication middleware refusing every caller in front of :func:`ok_app`."""
    return AuthenticationMiddleware(ok_app, authenticator=RefusingAuthenticator())


def _identity_app() -> FastAPI:
    app = FastAPI()

    @app.get(GUARDED_PATH)
    async def who() -> dict[str, Any]:
        identity = current_identity()
        return {
            "subject": identity.subject,
            "roles": list(identity.roles),
            "mechanism": identity.mechanism,
            "email": identity.attribute("email"),
        }

    return app


@pytest.fixture
def guarded_app() -> GuardedApp:
    def build(authenticator: Authenticator, *, exclude_paths: tuple[str, ...] = ()) -> FastAPI:
        app = _identity_app()

        @app.get(OPEN_PATH)
        async def health() -> dict[str, str]:
            return {"subject": current_identity().subject}

        @app.get("/boom")
        async def boom() -> dict[str, str]:
            raise RuntimeError("handler exploded")

        app.add_middleware(
            AuthenticationMiddleware, authenticator=authenticator, exclude_paths=exclude_paths
        )
        return app

    return build


@pytest.fixture
def guarded_get(asgi_client: AsgiClient) -> GuardedGet:
    async def get(app: FastAPI, path: str, subject: str | None = None) -> httpx.Response:
        headers = {} if subject is None else {SUBJECT_HEADER: subject}
        async with asgi_client(app, raise_app_exceptions=False) as client:
            return await client.get(path, headers=headers)

    return get


@pytest.fixture
def guarded_call() -> GuardedCall:
    async def call(
        authenticator: Authenticator, *headers: tuple[bytes, bytes]
    ) -> list[dict[str, Any]]:
        middleware = AuthenticationMiddleware(ok_app, authenticator=authenticator)
        with active_trace_id(TRACE_ID):
            return await AsgiRecorder().call(
                middleware, http_scope(path=GUARDED_PATH, headers=list(headers))
            )

    return call


@pytest.fixture
def bearer() -> Callable[[str], RequestCredentials]:
    """What a request carrying *token* as its bearer credential shows an authenticator."""

    def credentials(token: str) -> RequestCredentials:
        return make(RequestCredentials, headers={"authorization": f"Bearer {token}"}, path="/")

    return credentials


@pytest.fixture
def issuer_config() -> IssuerConfig:
    def config(key: str, algorithm: str = "EdDSA", /, **overrides: Any) -> JwtIssuerConfig:
        settings: dict[str, Any] = {
            "signing_key": Secret(key),
            "algorithm": algorithm,
            "audience": AUDIENCE,
            "issuer": ISSUER,
            "roles_claim": ROLES_CLAIM,
            "ttl_seconds": 900,
            "kid": KID,
            **overrides,
        }
        return JwtIssuerConfig(**settings)

    return config


@pytest.fixture
def hmac_config(secret_file: SecretFile) -> HmacConfig:
    def config(**overrides: Any) -> JwtAuthConfig:
        settings: dict[str, Any] = {"secret_path": secret_file(), "algorithms": ("HS256",)}
        return JwtAuthConfig(**{**settings, **overrides})

    return config


@pytest.fixture
def jwt_get() -> JwtGet:
    def get(
        config: JwtAuthConfig, authorization: str | None = None, path: str = GUARDED_PATH
    ) -> httpx.Response:
        app = _identity_app()
        app.add_middleware(JwtAuthMiddleware, config=config)
        headers = {} if authorization is None else {"Authorization": authorization}
        with TestClient(app, raise_server_exceptions=False) as client:
            return client.get(path, headers=headers)

    return get
