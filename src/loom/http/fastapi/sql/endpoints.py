"""Generic per-connection SQL endpoint mounting and envelope encoding.

Implements the optional REST surface of the SQL subsystem: one ``POST``
route per connection that opted in with ``sql_endpoint.enabled`` **and** an
explicit ``sql_endpoint.auth`` value. The request body only admits
``{sql, roles?, parameters?, limit?, offset?}`` — backend settings are rejected
by schema — and the response is the single :class:`SqlQueryResult` envelope
encoded in one pass by the encoder of :mod:`loom.http.json`.

Roles are bound to the authenticated identity: when the configured
authentication mechanism binds roles to the caller, the effective roles are the
ones that identity holds intersected with the allowlist, and the body ``roles``
can only narrow them.  The endpoint never learns which mechanism that was.

Errors reuse the framework standard body (``code``/``message``/``trace_id``)
through :class:`~loom.http.errors.HttpErrorMapper`, exactly as the router
runtime does. :class:`~loom.http.fastapi.sql.exposure.SqlExposure` decides
which connections are served and mounts one :class:`SqlEndpoint` for each.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from http import HTTPStatus
from typing import Any

import msgspec
from fastapi import FastAPI, HTTPException
from starlette.requests import Request
from starlette.responses import Response

from loom.core.errors import BODY_FIELD, CodedError, RuleViolationError
from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.core.model import LoomFrozenStruct
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresKey
from loom.core.stores.sql.config import SqlConnectionConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.core.tracing import get_trace_id
from loom.http.asgi import (
    MALFORMED_BODY_ERRORS,
    HttpErrorResponse,
    RequestBodyLimit,
)
from loom.http.auth.middleware import RequestCaller
from loom.http.errors import HttpErrorMapper
from loom.http.event import HttpEvent, HttpKey
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.response import MsgspecJSONResponse
from loom.http.json import ENCODER

_logger = logging.getLogger(__name__)
_error_mapper = HttpErrorMapper()

_BODY_OVERHEAD_BYTES = 64 * 1024


class _SqlQueryRequest(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Body accepted by the SQL endpoint — never backend settings.

    ``roles`` may only narrow the roles the verified identity already holds;
    it never selects a role on its own.
    """

    sql: str
    roles: tuple[str, ...] | None = None
    parameters: dict[str, Any] | None = None
    limit: int | None = None
    offset: int = 0


_REQUEST_DECODER = msgspec.json.Decoder(_SqlQueryRequest)


class _SqlJSONResponse(MsgspecJSONResponse):
    """Envelope response encoded once by the shared HTTP encoder."""

    def render(self, content: object) -> bytes:
        """Encode *content* to JSON bytes in a single pass."""
        return ENCODER.encode(content)


@dataclass(frozen=True, slots=True)
class SqlEndpoint:
    """The ``POST`` route serving SQL queries over one connection.

    In an application that authenticates, the caller is verified first,
    before the body is read. The roles are resolved before the span opens,
    so a refused request opens none: through the caller's identity when
    *bound_mechanism* names the mechanism binding them, else from the body
    alone. The service checks them again as the last barrier.

    Args:
        name: The connection served.
        connection: Its configuration.
        service: Policy-applying SQL query service running the statements.
        observability: Runtime emitting one span per request.
        bound_mechanism: The mechanism binding the caller's roles to this
            connection; ``None`` when the connection is single-role by config.
        auth: The application's resolved authentication; when it verifies
            callers, an anonymous one is refused.
    """

    name: str
    connection: SqlConnectionConfig
    service: SqlQueryService
    observability: Observability
    bound_mechanism: str | None
    auth: ResolvedAuth

    @property
    def path(self) -> str:
        """Where the route is mounted."""
        return self.connection.sql_endpoint.mount_path(self.name)

    @property
    def route_name(self) -> str:
        """The name of the route and of its span."""
        return f"execute_sql_{self.name}"

    def mount_on(self, app: FastAPI) -> None:
        """Register the route on *app* and announce it with a startup WARNING.

        The route needs no wrapper: its endpoint takes the bare request, so
        nothing is resolved before :meth:`serve` asks the lock.
        """
        app.add_api_route(
            self.path,
            self.serve,
            methods=["POST"],
            name=self.route_name,
            include_in_schema=self.connection.sql_endpoint.include_in_schema,
        )
        _logger.warning(
            HttpEvent.SQL_ENDPOINT_MOUNTED,
            extra={
                LogField.HTTP_ROUTE: self.path,
                StoresKey.CONNECTION: self.name,
                HttpKey.ROLES_BOUND: self.bound_mechanism is not None,
            },
        )

    async def serve(self, request: Request) -> Response:
        """Answer one query with the envelope, or with the framework standard error body.

        The caller is read first, before the body and outside the failure
        handling: this is the route's lock, and a refusal or an outage is its
        answer, never a failure of the endpoint.
        """
        identity = await RequestCaller.from_scope(request.scope).identity_for(
            self.path, is_locked=self.auth.authenticates
        )
        try:
            return await self._answer(request, identity)
        except HTTPException:
            raise
        except CodedError as exc:
            response = _error_mapper.response_for(exc)
            http_error = response.to_exception(HTTPException)
            if response.status >= HTTPStatus.INTERNAL_SERVER_ERROR:
                _logger.error(
                    HttpEvent.SQL_ENDPOINT_FAILED,
                    extra={StoresKey.CONNECTION: self.name},
                    exc_info=exc,
                )
            raise http_error from exc
        except Exception:
            _logger.exception(
                HttpEvent.SQL_ENDPOINT_UNHANDLED, extra={StoresKey.CONNECTION: self.name}
            )
            return MsgspecJSONResponse.internal_error()

    async def _answer(self, request: Request, identity: Identity) -> Response:
        """Read, decode, authorise and run the query of *request* as *identity*."""
        body_limit = RequestBodyLimit(self.connection.max_sql_bytes + _BODY_OVERHEAD_BYTES)
        body = await body_limit.read(request)
        if body is None:
            too_large = HttpErrorResponse.payload_too_large(body_limit.max_bytes)
            raise too_large.to_exception(HTTPException)
        query = self._decode(body)
        requested = (
            self.connection.roles_for_identity(self.name, identity, query.roles)
            if self.bound_mechanism is not None
            else query.roles
        )
        roles = self.connection.roles_for_system(self.name, requested)
        with self.observability.span(
            Scope.USE_CASE,
            self.route_name,
            trace_id=get_trace_id(),
            route=self.path,
            method="POST",
            status_code=int(HTTPStatus.OK),
            read_only=self.connection.readonly,
            roles=",".join(roles),
            mechanism=identity.mechanism,
        ):
            result = await self.service.execute(
                query.sql,
                connection=self.name,
                roles=requested,
                parameters=query.parameters,
                limit=query.limit,
                offset=query.offset,
            )
        return _SqlJSONResponse(content=result)

    def _decode(self, body: bytes) -> _SqlQueryRequest:
        """Decode and validate the request body at the input edge.

        Raises:
            RuleViolationError: When the body does not fit the schema or its
                statement exceeds ``max_sql_bytes``.
            HTTPException: The standard 400 when the body is not JSON.
        """
        try:
            query = _REQUEST_DECODER.decode(body)
        except msgspec.ValidationError as exc:
            raise RuleViolationError(BODY_FIELD, str(exc)) from exc
        except MALFORMED_BODY_ERRORS as exc:
            raise HttpErrorResponse.malformed_body().to_exception(HTTPException) from exc
        if not self.connection.admits_statement(query.sql):
            raise RuleViolationError(
                "sql", f"SQL statement exceeds max_sql_bytes ({self.connection.max_sql_bytes})"
            )
        return query
