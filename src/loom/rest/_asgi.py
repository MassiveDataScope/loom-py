"""Pure ASGI request guards: the body size limit and the standard error reply.

Neither uvicorn nor Starlette caps the size of a request body: an endpoint that
calls ``await request.body()`` will happily buffer whatever the client keeps
sending, and a chunked upload with no end takes the worker down with it.

:class:`RequestBodyLimit` is the one rule "a body may not exceed ``max_bytes``".
:class:`BodySizeLimitMiddleware` applies the application's limit to every route,
routes mounted by hand included; endpoints with a stricter budget, the SQL and
agent endpoints for instance, read their body through their own limit on top.

:class:`HttpErrorResponse` is the standard error reply: a status, its headers
and the ``code``/``message``/``trace_id`` detail. The body cap and the
authentication middleware send it as raw ASGI messages; the FastAPI layer turns
it into an ``HTTPException`` through :class:`~loom.rest.errors.HttpErrorMapper`.
Nothing here imports FastAPI or Starlette.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from http import HTTPStatus
from typing import Any, Protocol

import msgspec

from loom.core.tracing import get_trace_id
from loom.rest.constants import ErrorField

_Scope = dict[str, Any]
_Receive = Callable[[], Awaitable[dict[str, Any]]]
_Send = Callable[[dict[str, Any]], Awaitable[None]]
_ASGIApp = Callable[[_Scope, _Receive, _Send], Awaitable[None]]

DEFAULT_MAX_BODY_BYTES = 1024 * 1024
"""Body budget applied to every route unless the application raises it."""

MALFORMED_BODY_ERRORS: tuple[type[Exception], ...] = (
    msgspec.DecodeError,
    UnicodeDecodeError,
    RecursionError,
)
"""Decoder errors that mean the body is not well-formed JSON."""
_HTTP_SCOPE = "http"
_REQUEST_MESSAGE = "http.request"
_CONTENT_LENGTH = "content-length"
_RAW_CONTENT_LENGTH = _CONTENT_LENGTH.encode("ascii")
_CLOSE_CONNECTION = (("connection", "close"),)


class _StreamedRequest(Protocol):
    """A request whose body arrives as a stream, such as Starlette's ``Request``."""

    @property
    def headers(self) -> Mapping[str, str]: ...

    def stream(self) -> AsyncIterator[bytes]: ...


@dataclass(frozen=True, slots=True)
class HttpErrorResponse:
    """The standard error reply: a status, its headers and the error detail.

    Its body is ``{"detail": {"code", "message", "trace_id"}}``, the shape
    every error of the framework has, and its ``trace_id`` is the active one,
    or ``null`` when there is none.

    Args:
        status: HTTP status of the reply.
        code: Stable machine-readable code.
        message: Text safe to show the caller.
        headers: Headers sent after ``content-type`` and ``content-length``.
    """

    status: HTTPStatus
    code: str
    message: str
    headers: tuple[tuple[str, str], ...] = ()

    @classmethod
    def payload_too_large(cls, max_bytes: int) -> HttpErrorResponse:
        """Return the ``413`` of a body over *max_bytes*."""
        return cls(
            HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
            "payload_too_large",
            f"Request body exceeds the maximum accepted size ({max_bytes} bytes)",
        )

    @classmethod
    def malformed_body(cls) -> HttpErrorResponse:
        """Return the ``400`` of a body that is not well-formed JSON.

        The message is fixed, so the offending input is never echoed back.
        """
        return cls(HTTPStatus.BAD_REQUEST, "bad_request", "Request body is not valid JSON")

    def detail(self) -> dict[str, Any]:
        """Return ``code``, ``message`` and the active trace id, keyed by :class:`ErrorField`."""
        return {
            ErrorField.CODE: self.code,
            ErrorField.MESSAGE: self.message,
            ErrorField.TRACE_ID: get_trace_id(),
        }

    async def send(self, send: _Send) -> None:
        """Write this reply as the two ASGI messages of a response.

        Args:
            send: ASGI send callable of the request being refused.
        """
        body = msgspec.json.encode({"detail": self.detail()})
        headers = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
            *(
                (name.lower().encode("ascii"), value.encode("ascii"))
                for name, value in self.headers
            ),
        ]
        await send({"type": "http.response.start", "status": self.status.value, "headers": headers})
        await send({"type": "http.response.body", "body": body})


class BodyTooLarge(Exception):
    """Raised while reading a request body that exceeds its limit.

    :class:`BodySizeLimitMiddleware` raises it from the ``receive`` channel
    and answers the ``413`` itself, whatever the application answers.
    :meth:`RequestBodyLimit.read` takes a refusal a limit made as a refused
    body; one raised by other code, a custom ``receive`` for instance, is
    none of the limit's business and propagates.

    Args:
        max_bytes: Limit that was exceeded.
        limit: The limit that refused the body, or ``None`` when other code
            raised this.
    """

    def __init__(self, max_bytes: int, *, limit: RequestBodyLimit | None = None) -> None:
        self.max_bytes = max_bytes
        self.limit = limit
        super().__init__(HttpErrorResponse.payload_too_large(max_bytes).message)


@dataclass(frozen=True, slots=True)
class RequestBodyLimit:
    """The one rule "a request body may not exceed ``max_bytes``".

    The declared ``Content-Length`` is only a fast path for honest clients;
    counting what actually arrives is the authoritative check, and it also
    covers chunked bodies and lying headers.

    Args:
        max_bytes: Largest accepted body, in bytes.
    """

    max_bytes: int

    def is_exceeded_by(self, size: int) -> bool:
        """Whether *size* bytes are over the limit."""
        return size > self.max_bytes

    def is_exceeded_by_content_length(self, raw: str | bytes | None) -> bool:
        """Whether the declared ``Content-Length`` is over the limit.

        *raw* is the header value as the server gave it: ``bytes`` from an ASGI
        scope, ``str`` from a Starlette request. An absent or unusable header is
        not over the limit: the counted read still applies.
        """
        if raw is None:
            return False
        try:
            return self.is_exceeded_by(int(raw))
        except ValueError:
            return False

    async def read(self, request: _StreamedRequest) -> bytes | None:
        """Return the whole body of *request*, or ``None`` when a limit refused it.

        The read stops as soon as the declared or the received size is over
        this limit, so it never buffers more than the limit. A body the
        application's limit cut while it was read is refused too.

        Raises:
            BodyTooLarge: One that no limit made, from the request's stream.
        """
        if self.is_exceeded_by_content_length(request.headers.get(_CONTENT_LENGTH)):
            return None
        received = 0
        parts: list[bytes] = []
        try:
            async for chunk in request.stream():
                received += len(chunk)
                if self.is_exceeded_by(received):
                    return None
                parts.append(chunk)
        except BodyTooLarge as refusal:
            if refusal.limit is None:
                raise
            return None
        return b"".join(parts)


class BodySizeLimitMiddleware:
    """Reject request bodies larger than *max_bytes*, without buffering them.

    Two layers, because a cap that trusts the client is not a cap:

    1. A declared ``Content-Length`` above the budget is refused before the
       application runs at all.
    2. The ``receive`` channel is wrapped and counts what actually arrives, so
       a chunked body or a lying header is cut as soon as it crosses the line.

    Non-HTTP scopes (WebSocket, lifespan) are passed through unchanged.

    Args:
        app: The ASGI application to wrap.
        max_bytes: Maximum accepted body size.

    Example::

        app.add_middleware(BodySizeLimitMiddleware, max_bytes=2 * 1024 * 1024)
    """

    def __init__(self, app: _ASGIApp, *, max_bytes: int = DEFAULT_MAX_BODY_BYTES) -> None:
        self._app = app
        self._limit = RequestBodyLimit(max_bytes)
        self._refusal = replace(
            HttpErrorResponse.payload_too_large(max_bytes), headers=_CLOSE_CONNECTION
        )

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Cap the body of one HTTP request, or pass the scope through."""
        if scope["type"] != _HTTP_SCOPE:
            await self._app(scope, receive, send)
            return

        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
        content_length = next(
            (value for name, value in headers if name.lower() == _RAW_CONTENT_LENGTH), None
        )
        if self._limit.is_exceeded_by_content_length(content_length):
            await self._refusal.send(send)
            return

        capped = _CappedRequest(receive, send, self._limit, self._refusal)
        try:
            await self._app(scope, capped.receive, capped.send)
        except BodyTooLarge:
            await capped.answer_if_unanswered()


class _CappedRequest:
    """Counts the body of one request and owns the ``413`` that replaces it.

    Raising from ``receive`` alone is not enough: frameworks wrap body-parsing
    failures in their own error — FastAPI turns any of them into a ``400`` —
    so the refusal would reach the caller mislabelled.  Once the limit is
    crossed, whatever the application decides to answer is dropped in favour of
    the ``413``.
    """

    def __init__(
        self,
        receive: _Receive,
        send: _Send,
        limit: RequestBodyLimit,
        refusal: HttpErrorResponse,
    ) -> None:
        self._receive = receive
        self._send = send
        self._limit = limit
        self._refusal = refusal
        self._received = 0
        self._exceeded = False
        self._answered = False

    async def receive(self) -> dict[str, Any]:
        """Return the next ASGI message, refusing to read past the limit."""
        message = await self._receive()
        if message["type"] != _REQUEST_MESSAGE:
            return message
        self._received += len(message.get("body", b""))
        if self._limit.is_exceeded_by(self._received):
            self._exceeded = True
            raise BodyTooLarge(self._limit.max_bytes, limit=self._limit)
        return message

    async def send(self, message: dict[str, Any]) -> None:
        """Forward *message*, or replace the response once the limit was crossed."""
        if not self._exceeded:
            await self._send(message)
            return
        if message["type"] == "http.response.start":
            await self.answer_if_unanswered()

    async def answer_if_unanswered(self) -> None:
        """Emit the ``413`` unless it was already sent for this request."""
        if self._answered:
            return
        self._answered = True
        await self._refusal.send(self._send)
