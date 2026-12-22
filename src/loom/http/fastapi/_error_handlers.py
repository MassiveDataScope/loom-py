"""One error body for the whole API.

FastAPI answers validation failures with its own shape — a list of dicts
carrying ``type``/``loc``/``msg``/``input``/``url`` — while the framework
answers everything else with ``code``/``message``/``trace_id``.  A client
therefore had to parse two formats, the failing *input* was echoed back, and a
link to the Pydantic documentation advertised the internals.

Registering these handlers makes every error of the application look the same,
correlatable by ``trace_id`` and free of internal detail.
"""

from __future__ import annotations

import logging
from http import HTTPStatus
from typing import Any, cast

from fastapi import HTTPException
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from starlette.applications import Starlette
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import Response

from loom.core.errors import BODY_FIELD, CodedError, Unauthenticated
from loom.core.errors.codes import ErrorCode
from loom.core.log_names import LogField
from loom.core.tracing import get_trace_id
from loom.http._asgi import ErrorField
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.middleware import RequestCaller
from loom.http.errors import HttpErrorMapper
from loom.http.event import HttpEvent
from loom.http.fastapi._response import MsgspecJSONResponse

_VALIDATION_MESSAGE = "Request validation failed"
_FALLBACK_CODE = "http_error"
_BODY_LOCATION = "body"

_logger = logging.getLogger(__name__)


def register_error_handlers(app: Starlette) -> None:
    """Normalise validation and HTTP errors to the framework error body.

    Starlette's own ``HTTPException`` (the routing ``404`` and ``405``) answers
    with FastAPI's default handler, ``Allow`` header included, on a bare
    Starlette application too. A refusal of the lock every private route asks
    (:meth:`~loom.http.auth.middleware.RequestCaller.identity_for`) answers
    its ``401`` or ``503`` wherever it is raised, a hand-added route included.

    Args:
        app: Application whose exception handlers are being configured.
    """
    handlers = _ErrorHandlers()
    app.add_exception_handler(RequestValidationError, handlers.validation_error)
    app.add_exception_handler(HTTPException, handlers.http_exception)
    app.add_exception_handler(StarletteHTTPException, handlers.starlette_exception)
    app.add_exception_handler(Unauthenticated, handlers.refused_caller)
    app.add_exception_handler(AuthenticationUnavailable, handlers.refused_caller)


class _ErrorHandlers:
    """Map request exceptions to responses and preserve the caller challenge."""

    def __init__(self) -> None:
        self._mapper = HttpErrorMapper()

    async def refused_caller(self, request: Request, exc: Exception) -> Response:
        """Answer a refused or unverifiable caller with the mapped error and its challenge."""
        refusal = self._mapper.response_for(cast(CodedError, exc)).to_exception(HTTPException)
        return await self.http_exception(request, refusal)

    async def validation_error(self, request: Request, exc: Exception) -> Response:
        """Answer a request-validation failure with the framework error body."""
        del request
        violations = _violations(exc) if isinstance(exc, RequestValidationError) else ()
        return self._response(
            HTTPStatus.UNPROCESSABLE_ENTITY,
            {
                ErrorField.CODE: ErrorCode.RULE_VIOLATIONS.value,
                ErrorField.MESSAGE: _VALIDATION_MESSAGE,
                ErrorField.TRACE_ID: get_trace_id(),
                ErrorField.VIOLATIONS: list(violations),
            },
        )

    async def http_exception(self, request: Request, exc: Exception) -> Response:
        """Answer an ``HTTPException`` with the framework error body."""
        if not isinstance(exc, HTTPException):  # pragma: no cover
            raise exc
        status_code = exc.status_code
        raw_detail = exc.detail
        detail: dict[str, Any]
        if isinstance(raw_detail, dict) and ErrorField.CODE in raw_detail:
            detail = {ErrorField.TRACE_ID: get_trace_id(), **raw_detail}
        else:
            message = raw_detail if isinstance(raw_detail, str) else str(raw_detail)
            if exc.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR:
                _logger.error(
                    HttpEvent.HTTP_ERROR_SERVED,
                    extra={LogField.HTTP_RESPONSE_STATUS_CODE: exc.status_code},
                    exc_info=exc,
                )
            detail = {
                ErrorField.CODE: _code_for(exc.status_code),
                ErrorField.MESSAGE: self._mapper.public_message(exc.status_code, message),
                ErrorField.TRACE_ID: get_trace_id(),
            }
        response = self._response(status_code, detail, dict(exc.headers) if exc.headers else None)
        return self._with_challenge(request, response)

    async def starlette_exception(self, request: Request, exc: Exception) -> Response:
        """Keep Starlette's error body and fill any missing 401 challenge."""
        response = await http_exception_handler(request, cast(StarletteHTTPException, exc))
        return self._with_challenge(request, response)

    @staticmethod
    def _response(
        status_code: int, detail: dict[str, Any], headers: dict[str, str] | None = None
    ) -> MsgspecJSONResponse:
        """Encode the standard detail envelope."""
        return MsgspecJSONResponse(
            status_code=status_code, content={"detail": detail}, headers=headers
        )

    @staticmethod
    def _with_challenge(request: Request, response: Response) -> Response:
        """Supply the mounted mechanism's challenge when the response needs one."""
        RequestCaller.from_scope(request.scope).add_challenge(
            response.status_code, response.raw_headers
        )
        return response


def _code_for(status: int) -> str:
    """Derive a stable machine-readable code from an HTTP status."""
    try:
        return HTTPStatus(status).phrase.lower().replace(" ", "_")
    except ValueError:
        return _FALLBACK_CODE


def _violations(exc: RequestValidationError) -> tuple[dict[str, str], ...]:
    """Project Pydantic errors onto the framework's ``field``/``message`` pairs.

    The offending value and the documentation URL are deliberately dropped:
    echoing input back is a reflection primitive, and the URL advertises which
    validation stack is running.
    """
    return tuple(
        {
            ErrorField.FIELD.value: _field_of(error.get("loc", ())),
            ErrorField.MESSAGE.value: str(error.get("msg", "")),
        }
        for error in exc.errors()
    )


def _field_of(location: Any) -> str:
    """Render a Pydantic error location as a dotted field path."""
    if not isinstance(location, (list, tuple)):
        return str(location)
    parts = [str(part) for part in location if str(part) != _BODY_LOCATION]
    return ".".join(parts) if parts else BODY_FIELD
