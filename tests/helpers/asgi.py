"""ASGI seams for tests: a raw driver, identity middlewares, failing transports and handlers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import Response

from loom.core.identity import Identity, reset_identity, set_identity
from loom.http.asgi import BodySizeLimitMiddleware, BodyTooLarge
from tests.helpers.authenticators import SUBJECT_HEADER

_ASGIApp = Callable[[Any, Any, Any], Awaitable[None]]


def http_scope(**overrides: Any) -> dict[str, Any]:
    """An HTTP ``GET /`` scope without headers, with *overrides* on top."""
    return {"type": "http", "method": "GET", "path": "/", "headers": [], **overrides}


async def ok_app(scope: Any, receive: Any, send: Any) -> None:
    """ASGI app starting a ``200`` response, the route a middleware lets through."""
    await send({"type": "http.response.start", "status": 200, "headers": []})


class AsgiRecorder:
    """Drives an ASGI app directly and keeps every message it sends.

    Its ``receive`` never yields a body: the apps driven through it read none.
    """

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def receive(self) -> dict[str, Any]:
        """Report the client gone: there is no request body to deliver."""
        return {"type": "http.disconnect"}

    async def send(self, message: dict[str, Any]) -> None:
        """Keep *message*."""
        self.sent.append(message)

    async def call(self, app: _ASGIApp, scope: dict[str, Any]) -> list[dict[str, Any]]:
        """Serve *scope* through *app* and return the messages sent so far."""
        await app(scope, self.receive, self.send)
        return self.sent

    @property
    def statuses(self) -> list[int | None]:
        """The status of each sent message, ``None`` for the messages that carry none."""
        return [message.get("status") for message in self.sent]

    @property
    def start_headers(self) -> dict[bytes, bytes]:
        """The headers of the first ``http.response.start`` message sent."""
        start = next(m for m in self.sent if m["type"] == "http.response.start")
        return dict(start["headers"])


class FixedIdentityMiddleware:
    """Publishes *identity* for every HTTP request, standing in for any mechanism.

    Args:
        app: The application to wrap.
        identity: The caller every request is served as.
    """

    def __init__(self, app: _ASGIApp, *, identity: Identity) -> None:
        self._app = app
        self._identity = identity

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Serve *scope* as the fixed caller, resetting the identity afterwards."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        token = set_identity(self._identity)
        try:
            await self._app(scope, receive, send)
        finally:
            reset_identity(token)


class HeaderIdentityMiddleware:
    """Publishes the subject a request's :data:`SUBJECT_HEADER` names; anonymous without it.

    Args:
        app: The application to wrap.
    """

    header = SUBJECT_HEADER.encode()

    def __init__(self, app: _ASGIApp) -> None:
        self._app = app

    def subject_of(self, scope: Any) -> str | None:
        """The subject the scope's header names, ``None`` when it names none."""
        return next(
            (
                value.decode()
                for key, value in scope.get("headers", [])
                if key.lower() == self.header
            ),
            None,
        )

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Serve *scope* as the subject its header names, resetting the identity afterwards."""
        subject = self.subject_of(scope)
        if scope["type"] != "http" or subject is None:
            await self._app(scope, receive, send)
            return
        await FixedIdentityMiddleware(
            self._app, identity=Identity(subject=subject, mechanism="header")
        )(scope, receive, send)


class RaisingReceive:
    """ASGI middleware whose ``receive`` raises *error*: a transport failing while a body is read.

    Args:
        app: The application to wrap.
        error: Raised by every ``receive`` call.
    """

    def __init__(self, app: _ASGIApp, *, error: Exception) -> None:
        self._app = app
        self._error = error

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Serve *scope* with a ``receive`` that raises."""

        async def raise_error() -> dict[str, Any]:
            raise self._error

        await self._app(scope, raise_error, send)


class AnotherRequestsRefusal:
    """ASGI middleware whose ``receive`` raises the refusal a body cap made for another request.

    The refusal is the one a 7-byte :class:`BodySizeLimitMiddleware` really
    raised while reading an 8-byte body, so it is no refusal of this request.

    Args:
        app: The application to wrap.
    """

    def __init__(self, app: _ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Serve *scope* with a ``receive`` that raises another request's refusal."""
        refusals: list[BodyTooLarge] = []

        async def read(scope: Any, receive: Any, send: Any) -> None:
            try:
                await receive()
            except BodyTooLarge as refusal:
                refusals.append(refusal)
                raise

        async def eight_bytes() -> dict[str, Any]:
            return {"type": "http.request", "body": b"x" * 8, "more_body": False}

        async def discard(message: dict[str, Any]) -> None:
            """Drop the other request's response."""

        capped = BodySizeLimitMiddleware(read, max_bytes=7)
        await capped({"type": "http", "headers": []}, eight_bytes, discard)
        await RaisingReceive(self._app, error=refusals[0])(scope, receive, send)


class HttpExceptionRecorder:
    """Custom ``HTTPException`` handler that keeps every exception it answers."""

    def __init__(self) -> None:
        self.seen: list[HTTPException] = []

    async def __call__(self, request: Request, exc: Exception) -> Response:
        """Record *exc* and answer its status with no body."""
        assert isinstance(exc, HTTPException)
        self.seen.append(exc)
        return Response(status_code=exc.status_code)


async def failing_http_exception_handler(request: Request, exc: Exception) -> Response:
    """Custom ``HTTPException`` handler that fails on every call."""
    raise RuntimeError("the custom handler failed")
