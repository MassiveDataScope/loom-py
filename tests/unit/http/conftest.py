"""Fixtures shared by the HTTP unit tests."""

from __future__ import annotations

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

from loom.core.errors import CodedError
from loom.core.errors.codes import ErrorCode
from loom.core.tracing import active_trace_id, get_trace_id
from loom.http.asgi import BodySizeLimitMiddleware, TraceIdMiddleware
from loom.http.auth.abc import Authenticator
from loom.http.errors import HttpErrorMapper
from loom.http.fastapi.app import create_app
from tests.helpers.composition import ProjectFactory, fixture_project
from tests.unit.http.doubles import (
    HS256_SECRET,
    JWT_AUDIENCE,
    AsgiClient,
    CorsClient,
    EchoApp,
    JwtSection,
    SecretFile,
    SignToken,
    StreamedRequest,
)
from tests.unit.http.error_doubles import TRACE_ID, DeclaredError

__all__ = ["fixture_project"]

_NO_HEADERS: Mapping[str, Any] = MappingProxyType({})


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


@pytest.fixture
def asgi_client() -> AsgiClient:
    def client(app: Any, *, raise_app_exceptions: bool = True) -> httpx.AsyncClient:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions)
        return httpx.AsyncClient(transport=transport, base_url="http://testserver")

    return client


@pytest.fixture
def secret_file(tmp_path: Path) -> SecretFile:
    def write(content: str | bytes = HS256_SECRET) -> str:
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
            "audience": JWT_AUDIENCE,
            **overrides,
        }

    return section


@pytest.fixture
def sign() -> SignToken:
    def encode(
        key: Any = HS256_SECRET,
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
def trace_id() -> Iterator[str]:
    """Serve the test under :data:`TRACE_ID`, so an expected error body is a literal."""
    with active_trace_id(TRACE_ID):
        yield TRACE_ID


@pytest.fixture
def declared_error() -> DeclaredError:
    def build(
        http_status: object = None,
        *,
        message: str = "secret-host",
        code: str = ErrorCode.SYSTEM_ERROR,
        public_message: object = False,
        detail: Mapping[str, Any] | None = None,
    ) -> CodedError:
        error = CodedError(message, code=code)
        if http_status is not None:
            declared: Any = http_status
            error.http_status = declared
        flag: Any = public_message
        error.public_message = flag
        if detail is not None:
            published = dict(detail)
            error.public_detail = lambda: published  # type: ignore[method-assign]
        return error

    return build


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
