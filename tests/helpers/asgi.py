"""ASGI seams for tests: a raw driver, request middlewares, failing transports and handlers."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from opentelemetry.trace import Tracer
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import Response

from loom.core.identity import Identity, reset_identity, set_identity
from loom.http.asgi import BodySizeLimitMiddleware, BodyTooLarge
from loom.testing import make
from tests.helpers.authenticators import SUBJECT_HEADER

_ASGIApp = Callable[[Any, Any, Any], Awaitable[None]]

TRACE_ID = "trace-0001"
"""The trace id a test serves its requests under, so an expected body is a literal."""


def http_scope(**overrides: Any) -> dict[str, Any]:
    """An HTTP ``GET /`` scope without headers, with *overrides* on top."""
    return {"type": "http", "method": "GET", "path": "/", "headers": [], **overrides}


class RecordingApp:
    """ASGI app that keeps every scope it serves and starts a *status* response for each.

    Args:
        status: The status every response starts with.
    """

    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.scopes: list[dict[str, Any]] = []

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Keep *scope* and start the response."""
        self.scopes.append(scope)
        await send({"type": "http.response.start", "status": self.status, "headers": []})


class AsgiRecorder:
    """Drives an ASGI app directly and keeps every message it sends.

    Args:
        body: The whole request body ``receive`` delivers; without one it
            reports the client gone, for apps that read no body.
    """

    def __init__(self, body: bytes | None = None) -> None:
        self.sent: list[dict[str, Any]] = []
        self._body = body

    async def receive(self) -> dict[str, Any]:
        """Deliver the request body in one message, or report the client gone."""
        if self._body is None:
            return {"type": "http.disconnect"}
        return {"type": "http.request", "body": self._body, "more_body": False}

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


class StreamingClient(AsgiRecorder):
    """Posts one JSON body and stays connected until told to leave, as a streaming client does.

    :class:`AsgiRecorder` reports the client gone once the body is read; a
    streaming response listens for that concurrently with its frames, so this
    client waits on *leave* instead and only then reports itself gone.

    Args:
        body: The whole JSON request body.
        leave: Set when the client walks away; never set, the response runs to its end.
        on_frame: Called with every non-empty body chunk the moment it is sent;
            nobody watches the frames by default.

    Attributes:
        gone: Set once the disconnect was delivered to the application.
    """

    def __init__(
        self,
        body: bytes,
        *,
        leave: asyncio.Event,
        on_frame: Callable[[bytes], object] = lambda _chunk: None,
    ) -> None:
        super().__init__(body)
        self._leave = leave
        self._on_frame = on_frame
        self._delivered = False
        self.gone = asyncio.Event()

    @classmethod
    def leaving_after_first_frame(cls, body: bytes) -> StreamingClient:
        """A client that walks away as soon as the first frame reached the wire."""
        gone = asyncio.Event()
        return cls(body, leave=gone, on_frame=lambda _chunk: gone.set())

    async def receive(self) -> dict[str, Any]:
        """Deliver the body once, then wait for *leave* and report the client gone."""
        if not self._delivered:
            self._delivered = True
            return await super().receive()
        await self._leave.wait()
        self.gone.set()
        return {"type": "http.disconnect"}

    async def send(self, message: dict[str, Any]) -> None:
        """Keep *message* and hand a non-empty body chunk to ``on_frame``."""
        await super().send(message)
        if message["type"] == "http.response.body" and message.get("body"):
            self._on_frame(message["body"])

    @property
    def body(self) -> str:
        """Every body chunk sent so far, decoded."""
        return b"".join(
            message.get("body", b"")
            for message in self.sent
            if message["type"] == "http.response.body"
        ).decode("utf-8")

    async def post(self, app: _ASGIApp, path: str) -> int:
        """POST the body to *path* through *app* and return the response status."""
        scope = http_scope(
            method="POST",
            path=path,
            query_string=b"",
            headers=[(b"content-type", b"application/json")],
        )
        await self.call(app, scope)
        return next(status for status in self.statuses if status is not None)


class StalledClient(StreamingClient):
    """Stay connected while an ASGI send waits on a socket that stopped draining."""

    def __init__(self, body: bytes = b"", *, stall_on_frame: int = 2) -> None:
        self.leave = asyncio.Event()
        super().__init__(body, leave=self.leave)
        self.stalled = asyncio.Event()
        self.on_cancel: Callable[[], None] = lambda: None
        self._stall_on_frame = stall_on_frame

    async def send(self, message: dict[str, Any]) -> None:
        """Stall forever on the chosen body chunk, before that chunk reaches the client."""
        if message["type"] == "http.response.body" and message.get("body"):
            self._stall_on_frame -= 1
            if self._stall_on_frame == 0:
                self.stalled.set()
                try:
                    await asyncio.Future()
                finally:
                    self.on_cancel()
        await super().send(message)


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
            self._app, identity=make(Identity, subject=subject, mechanism="header")
        )(scope, receive, send)


class HostSpanMiddleware:
    """Opens a host SDK span around each HTTP request, as an OTEL HTTP instrumentation does.

    A pure-ASGI middleware, so its span is current in the endpoint's task.

    Args:
        app: The application to wrap.
        tracer: The host's own tracer, from a provider loom never installs.
    """

    span_name = "host:request"

    def __init__(self, app: _ASGIApp, *, tracer: Tracer) -> None:
        self._app = app
        self._tracer = tracer

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Serve *scope* inside a host request span when it is an HTTP request."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        with self._tracer.start_as_current_span(self.span_name):
            await self._app(scope, receive, send)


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
