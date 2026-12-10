"""Doubles, constants and factory signatures shared by the HTTP unit tests."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import Request

from loom.core.tracing import get_trace_id
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import JwtAuthConfig

ROLES_CLAIM = "loom_sql_roles"
"""The claim the HTTP tests' tokens carry the caller's roles in."""


class CorsClient(Protocol):
    """A client of a fixture project with the *cors* section, none when empty.

    With *authenticator*, the project declares ``custom`` authentication and uses it.
    """

    def __call__(
        self, cors: Mapping[str, Any] = ..., *, authenticator: Authenticator | None = ...
    ) -> TestClient: ...


class AsgiClient(Protocol):
    """An ``httpx`` client serving *app* in process, raising its errors unless told not to."""

    def __call__(self, app: Any, *, raise_app_exceptions: bool = ...) -> httpx.AsyncClient: ...


class SecretFile(Protocol):
    """Write *content* to a fresh file of the test's directory and return its path."""

    def __call__(self, content: str | bytes = ...) -> str: ...


class JwtSection(Protocol):
    """An ``app.rest.auth.jwt`` section verifying the ``jwt_auth`` secret, with *overrides*."""

    def __call__(self, **overrides: Any) -> dict[str, Any]: ...


class SignToken(Protocol):
    """A token for ``user-1`` expiring in *expires_in* seconds, signed by *key* with *claims*."""

    def __call__(
        self,
        key: Any = ...,
        algorithm: str = ...,
        *,
        headers: Mapping[str, Any] = ...,
        expires_in: int = ...,
        **claims: Any,
    ) -> str: ...


class EchoApp(Protocol):
    """An app echoing the size of a posted ``blob`` behind a *max_bytes* body cap."""

    def __call__(self, max_bytes: int) -> FastAPI: ...


class StreamedRequest(Protocol):
    """A request delivering *chunks* under *content_length*, and the messages left unread."""

    def __call__(
        self, chunks: list[bytes], content_length: str
    ) -> tuple[Request, list[dict[str, Any]]]: ...


class TraceCapturingApp:
    """ASGI app that keeps each scope and the trace id it ran under, and logs one record."""

    def __init__(self) -> None:
        self.seen_trace_id: str | None = None
        self.scopes: list[Any] = []

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        self.scopes.append(scope)
        self.seen_trace_id = get_trace_id()
        logging.getLogger("tests.middleware").info("rest.request_seen")
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b""})


class FailingApp:
    """ASGI app that raises *error* before sending anything."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        raise self._error


class HmacConfig(Protocol):
    """A :class:`JwtAuthConfig` verifying HS256 with a file holding *secret*, with *overrides*.

    The secret defaults to the ``jwt_auth`` one, which ``sign`` signs with.
    """

    def __call__(self, secret: str | bytes = ..., /, **overrides: Any) -> JwtAuthConfig: ...


@dataclass(frozen=True, slots=True)
class HeldFrames:
    """Encoded frames sent only once *release* is set, as a run that goes silent sends them."""

    frames: tuple[bytes, ...] = (b"one", b"two")
    release: asyncio.Event = field(default_factory=asyncio.Event)

    async def __aiter__(self) -> AsyncIterator[bytes]:
        """Wait for the release, then yield every frame."""
        await self.release.wait()
        for frame in self.frames:
            yield frame
