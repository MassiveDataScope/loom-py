"""Doubles, constants and factory signatures shared by the HTTP unit tests."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import Request

from loom.composition import Project, Recipe
from loom.core.di.container import LoomContainer
from loom.core.tracing import get_trace_id
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import JwtAuthConfig
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.testing.jwt_auth import TEST_AUDIENCE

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


@dataclass(frozen=True, slots=True)
class DeclaredJwt:
    """An ``app.rest.auth.jwt`` section reading the ``jwt_auth`` secret by name from a file.

    Args:
        secret_file: The file holding the secret the HTTP tests sign with.
    """

    secret_file: Path

    def section(self, **overrides: Any) -> dict[str, Any]:
        """The section, with *overrides*."""
        return {
            "secret": "${secrets:jwt_auth}",
            "algorithms": ["HS256"],
            "audience": TEST_AUDIENCE,
            **overrides,
        }

    @property
    def secrets(self) -> dict[str, Any]:
        """The ``secrets`` entry declaring where the secret is kept."""
        return {"jwt_auth": {"file": str(self.secret_file)}}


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


class ProjectLoader(Protocol):
    """Load a fixture project for the ``test`` environment with these sections."""

    def __call__(
        self,
        *,
        rest: dict[str, Any] | None = ...,
        sql: dict[str, Any] | None = ...,
        sections: Mapping[str, Any] | None = ...,
    ) -> Project: ...


class HookRuntime(FastAPIRuntime):
    """A FastAPI runtime whose recipe runs *callback* after seal instead of its own."""

    def __init__(self, callback: Callable[[LoomContainer], None]) -> None:
        super().__init__()
        self.callback = callback

    def recipe(self, project: Project) -> Recipe:
        return replace(super().recipe(project), after_seal=self.callback)


class CountingResolver:
    """Resolve ``${count:value}`` to ``value``, counting each read.

    Taking ``_root_`` keeps OmegaConf from caching the resolution, so every read counts.
    """

    name = "count"

    def __init__(self) -> None:
        self.reads = 0

    def resolve(self, key: str, _root_: object = None) -> str:
        self.reads += 1
        return key
