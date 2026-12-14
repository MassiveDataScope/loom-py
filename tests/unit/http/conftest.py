"""Fixtures shared by the HTTP unit tests."""

from __future__ import annotations

import logging
import tempfile
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any

import httpx
import jwt as pyjwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import Request

from loom.core.tracing import active_trace_id, get_trace_id
from loom.http.asgi import BodySizeLimitMiddleware, TraceIdMiddleware
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import JwtAuthConfig
from loom.http.errors import HttpErrorMapper
from loom.http.fastapi.app import create_app
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE, JwtTestAuth, jwt_test_auth
from tests.helpers.asgi import TRACE_ID
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.composition import ProjectFactory
from tests.helpers.loggers import CapturedLog
from tests.unit.http.doubles import (
    AsgiClient,
    CorsClient,
    EchoApp,
    HmacConfig,
    JwtSection,
    SecretFile,
    SignToken,
    StreamedRequest,
)

_NO_HEADERS: Mapping[str, Any] = MappingProxyType({})
"""An empty mapping default: no extra token headers, no CORS section."""


@pytest.fixture
def cors_client(fixture_project: ProjectFactory, auth_installer: AuthInstaller) -> CorsClient:
    def client(
        cors: Mapping[str, Any] = _NO_HEADERS, *, authenticator: Authenticator | None = None
    ) -> TestClient:
        rest: dict[str, Any] = {}
        if cors:
            rest["cors"] = dict(cors)
        if authenticator is not None:
            rest["auth"] = {"custom": True}
        packages = (auth_installer.package(authenticator),) if authenticator is not None else ()
        path = fixture_project(rest=rest, route_path="", packages=packages)
        return TestClient(create_app(path, environment="test"))

    return client


@pytest.fixture
def asgi_client() -> AsgiClient:
    def client(app: Any, *, raise_app_exceptions: bool = True) -> httpx.AsyncClient:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions)
        return httpx.AsyncClient(transport=transport, base_url="http://testserver")

    return client


@pytest.fixture
def jwt_auth() -> JwtTestAuth:
    """A fresh compliant JWT setup; its secret is the one the HTTP tests sign with."""
    return jwt_test_auth()


@pytest.fixture
def secret_file(tmp_path: Path, jwt_auth: JwtTestAuth) -> SecretFile:
    def write(content: str | bytes = jwt_auth.secret) -> str:
        handle, path = tempfile.mkstemp(dir=tmp_path, suffix=".key")
        with open(handle, "wb") as file:
            file.write(content.encode() if isinstance(content, str) else content)
        return path

    return write


@pytest.fixture
def jwt_section(secret_file: SecretFile) -> JwtSection:
    def section(**overrides: Any) -> dict[str, Any]:
        return {
            "secret_path": secret_file(),
            "algorithms": ["HS256"],
            "audience": TEST_AUDIENCE,
            **overrides,
        }

    return section


@pytest.fixture
def hmac_config(secret_file: SecretFile, jwt_auth: JwtTestAuth) -> HmacConfig:
    def config(secret: str | bytes = jwt_auth.secret, /, **overrides: Any) -> JwtAuthConfig:
        settings: dict[str, Any] = {"secret_path": secret_file(secret), "algorithms": ("HS256",)}
        return make(JwtAuthConfig, **{**settings, **overrides})

    return config


@pytest.fixture
def sign(jwt_auth: JwtTestAuth) -> SignToken:
    def encode(
        key: Any = jwt_auth.secret,
        algorithm: str = "HS256",
        *,
        headers: Mapping[str, Any] = _NO_HEADERS,
        expires_in: int = 3600,
        **claims: Any,
    ) -> str:
        payload = {"sub": "user-1", "exp": int(time.time()) + expires_in, **claims}
        return pyjwt.encode(payload, key, algorithm=algorithm, headers=dict(headers))

    return encode


@pytest.fixture
def mapper() -> HttpErrorMapper:
    return HttpErrorMapper()


@pytest.fixture
def misdeclaration_log(caplog: pytest.LogCaptureFixture) -> CapturedLog:
    """What the error mapper logged, at ERROR, while the test ran."""
    caplog.set_level(logging.ERROR, logger="loom.http.errors")
    return CapturedLog(caplog, "loom.http.errors")


@pytest.fixture
def trace_id() -> Iterator[str]:
    """Serve the test under :data:`TRACE_ID`, so an expected error body is a literal."""
    with active_trace_id(TRACE_ID):
        yield TRACE_ID


@pytest.fixture
def echo_app() -> EchoApp:
    def build(max_bytes: int) -> FastAPI:
        app = FastAPI()

        @app.post("/echo")
        async def echo(payload: dict[str, Any]) -> dict[str, int]:
            return {"size": len(payload.get("blob", ""))}

        app.add_middleware(BodySizeLimitMiddleware, max_bytes=max_bytes)
        return app

    return build


@pytest.fixture
def streamed_request() -> StreamedRequest:
    """Deliver request chunks and expose the messages that remain unread."""

    def build(chunks: list[bytes], content_length: str) -> tuple[Request, list[dict[str, Any]]]:
        unread: list[dict[str, Any]] = [
            {"type": "http.request", "body": chunk, "more_body": True} for chunk in chunks
        ]
        unread.append({"type": "http.request", "body": b"", "more_body": False})

        async def receive() -> dict[str, Any]:
            return unread.pop(0)

        headers = [(b"content-length", content_length.encode())]
        return Request({"type": "http", "headers": headers}, receive), unread

    return build


@pytest.fixture
def trace_client() -> TestClient:
    app = FastAPI()

    @app.get("/trace")
    async def trace() -> dict[str, str | None]:
        return {"trace_id": get_trace_id()}

    app.add_middleware(TraceIdMiddleware)
    return TestClient(app)
