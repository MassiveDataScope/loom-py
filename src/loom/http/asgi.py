"""Pure ASGI request guards: the body size limit, the standard error reply and its keys.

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
it into an ``HTTPException``. :class:`~loom.rest.errors.HttpErrorMapper` makes
one from a ``CodedError``.
:class:`ErrorField` names the keys of every error detail of the framework.

The REST and agent surfaces both read through these, so this module imports
only the standard library, ``msgspec`` and :mod:`loom.core`: never FastAPI,
Starlette, :mod:`loom.rest` or :mod:`loom.ai`.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from enum import StrEnum
from http import HTTPStatus
from typing import Any, ClassVar, Protocol, TypeVar

import msgspec

from loom.core.tracing import get_trace_id

_Scope = dict[str, Any]
_Receive = Callable[[], Awaitable[dict[str, Any]]]
_Send = Callable[[dict[str, Any]], Awaitable[None]]
_ASGIApp = Callable[[_Scope, _Receive, _Send], Awaitable[None]]
_Exception = TypeVar("_Exception", bound=Exception)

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


class ErrorField(StrEnum):
    """Keys used in all HTTP error response bodies.

    Using ``StrEnum`` guarantees JSON serialisation produces plain strings
    while keeping references typo-proof and IDE-navigable.

    Example response body::

        {
            "code": "not_found",
            "message": "User with id=42 not found",
            "entity": "User",
            "id": 42,
            "trace_id": "abc-123"
        }
    """

    CODE = "code"
    MESSAGE = "message"
    TRACE_ID = "trace_id"
    ENTITY = "entity"
    ID = "id"
    VIOLATIONS = "violations"
    FIELD = "field"
    COMMITTED = "committed"
    REASON = "reason"
    MISSING = "missing"


class _StreamedRequest(Protocol):
    """A request whose body arrives as a stream, such as Starlette's ``Request``."""

    @property
    def headers(self) -> Mapping[str, str]: ...

    def stream(self) -> AsyncIterator[bytes]: ...


@dataclass(frozen=True, slots=True)
class HttpErrorResponse:
    """The standard error reply: a status, its headers and the error detail.

    Its body is ``{"detail": {"code", "message", "trace_id", *fields}}``, the
    shape every error of the framework has, and its ``trace_id`` is the active
    one, or ``null`` when there is none.

    Responses are unhashable because field values may be mutable.

    Args:
        status: HTTP status of the reply.
        code: Stable machine-readable code.
        message: Text safe to show the caller.
        headers: Headers sent after ``content-type`` and ``content-length``.
        fields: Extra detail ``(key, value)`` pairs, in order, after ``trace_id``.

    Raises:
        ValueError: A field uses a reserved detail key.
    """

    status: HTTPStatus
    code: str
    message: str
    headers: tuple[tuple[str, str], ...] = ()
    fields: tuple[tuple[str, Any], ...] = ()

    __hash__ = None

    RESERVED_KEYS: ClassVar[tuple[ErrorField, ...]] = (
        ErrorField.CODE,
        ErrorField.MESSAGE,
        ErrorField.TRACE_ID,
    )
    """The detail keys every reply owns; a field may not take one."""

    def __post_init__(self) -> None:
        overlap = self.reserved_fields(key for key, _ in self.fields)
        if overlap:
            names = ", ".join(sorted(overlap))
            raise ValueError(f"fields use reserved detail keys: {names}")

    @classmethod
    def reserved_fields(cls, keys: Iterable[str]) -> set[str]:
        """Return the supplied keys reserved for standard error detail."""
        return set[str](cls.RESERVED_KEYS).intersection(keys)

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
        """Return ``code``, ``message``, the active trace id and the fields.

        The first three are keyed by :class:`ErrorField`; each field keeps the
        key object it was given.
        """
        code_key, message_key, trace_key = self.RESERVED_KEYS
        return {
            code_key: self.code,
            message_key: self.message,
            trace_key: get_trace_id(),
            **dict(self.fields),
        }

    def to_exception(self, factory: Callable[..., _Exception]) -> _Exception:
        """Build an exception using the factory's status_code, detail and headers keywords."""
        return factory(
            status_code=self.status,
            detail=self.detail(),
            headers=dict(self.headers) or None,
        )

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
    :meth:`RequestBodyLimit.read` lets it propagate: an endpoint reading under
    the application's limit fails as on any unexpected error, and the
    middleware still answers the ``413``.

    Args:
        max_bytes: Limit that was exceeded.
    """

    def __init__(self, max_bytes: int) -> None:
        self.max_bytes = max_bytes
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
        """Return the whole body of *request*, or ``None`` when it is over this limit.

        The read stops as soon as the declared or the received size is over
        the limit, so it never buffers more than the limit. Whatever the
        request's stream raises, a ``BodyTooLarge`` from the application's
        limit included, propagates.
        """
        if self.is_exceeded_by_content_length(request.headers.get(_CONTENT_LENGTH)):
            return None
        received = 0
        parts: list[bytes] = []
        async for chunk in request.stream():
            received += len(chunk)
            if self.is_exceeded_by(received):
                return None
            parts.append(chunk)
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

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Cap the body of one HTTP request, or pass the scope through."""
        if scope["type"] != _HTTP_SCOPE:
            await self._app(scope, receive, send)
            return

        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
        content_length = next(
            (value for name, value in headers if name.lower() == _RAW_CONTENT_LENGTH), None
        )
        capped = _CappedRequest(receive, send, self._limit)
        if self._limit.is_exceeded_by_content_length(content_length):
            await capped.answer_if_unanswered()
            return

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
    the ``413``. The ``413`` is built only when it is sent, so a limit too
    large to print costs nothing until a body crosses it.
    """

    def __init__(self, receive: _Receive, send: _Send, limit: RequestBodyLimit) -> None:
        self._receive = receive
        self._send = send
        self._limit = limit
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
            raise BodyTooLarge(self._limit.max_bytes)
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
        refusal = HttpErrorResponse.payload_too_large(self._limit.max_bytes)
        await replace(refusal, headers=_CLOSE_CONNECTION).send(self._send)
