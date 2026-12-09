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
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import JwtAuthConfig, JwtIssuerConfig
from loom.http.auth.middleware import AuthenticationMiddleware, JwtAuthMiddleware
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE, TEST_ISSUER
from tests.helpers.asgi import AsgiRecorder, RecordingApp, http_scope
from tests.helpers.authenticators import SUBJECT_HEADER, RefusingAuthenticator
from tests.unit.http.auth.doubles import (
    GUARDED_PATH,
    KID,
    OPEN_PATH,
    GuardedApp,
    GuardedCall,
    GuardedGet,
    IssuerConfig,
    JwtGet,
)
from tests.unit.http.doubles import ROLES_CLAIM, AsgiClient


@pytest.fixture
def middleware() -> AuthenticationMiddleware:
    """The authentication middleware refusing every caller in front of :func:`RecordingApp()`."""
    return AuthenticationMiddleware(RecordingApp(), authenticator=RefusingAuthenticator())


@pytest.fixture
def identity_app() -> Callable[[], FastAPI]:
    """Build a fresh app whose guarded route answers with the identity it ran as."""

    def build() -> FastAPI:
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

    return build


@pytest.fixture
def guarded_app(identity_app: Callable[[], FastAPI]) -> GuardedApp:
    def build(authenticator: Authenticator, *, exclude_paths: tuple[str, ...] = ()) -> FastAPI:
        app = identity_app()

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
def guarded_call(trace_id: str) -> GuardedCall:
    async def call(
        authenticator: Authenticator, *headers: tuple[bytes, bytes]
    ) -> list[dict[str, Any]]:
        middleware = AuthenticationMiddleware(RecordingApp(), authenticator=authenticator)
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
            "audience": TEST_AUDIENCE,
            "issuer": TEST_ISSUER,
            "roles_claim": ROLES_CLAIM,
            "ttl_seconds": 900,
            "kid": KID,
            **overrides,
        }
        return make(JwtIssuerConfig, **settings)

    return config


@pytest.fixture
def jwt_get(identity_app: Callable[[], FastAPI]) -> JwtGet:
    def get(
        config: JwtAuthConfig, authorization: str | None = None, path: str = GUARDED_PATH
    ) -> httpx.Response:
        app = identity_app()
        app.add_middleware(JwtAuthMiddleware, config=config)
        headers = {} if authorization is None else {"Authorization": authorization}
        with TestClient(app, raise_server_exceptions=False) as client:
            return client.get(path, headers=headers)

    return get
