"""ASGI seams for tests: a failing transport, observing handlers and a mapped error."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import Response

from loom.core.errors import CodedError
from loom.http.asgi import BodySizeLimitMiddleware, BodyTooLarge
from loom.rest.errors import HttpErrorMapper
from loom.rest.fastapi._errors import http_exception_of

_ASGIApp = Callable[[Any, Any, Any], Awaitable[None]]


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


def exception_for(error: CodedError) -> HTTPException:
    """Return the ``HTTPException`` the mapper and the FastAPI converter make of *error*."""
    return http_exception_of(HttpErrorMapper().response_for(error))
