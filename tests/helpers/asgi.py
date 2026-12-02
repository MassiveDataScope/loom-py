"""ASGI seams for tests: a transport failing mid-read and a recording exception handler."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import Response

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


class HttpExceptionRecorder:
    """Custom ``HTTPException`` handler that keeps every exception it answers."""

    def __init__(self) -> None:
        self.seen: list[HTTPException] = []

    async def __call__(self, request: Request, exc: Exception) -> Response:
        """Record *exc* and answer its status with no body."""
        assert isinstance(exc, HTTPException)
        self.seen.append(exc)
        return Response(status_code=exc.status_code)
