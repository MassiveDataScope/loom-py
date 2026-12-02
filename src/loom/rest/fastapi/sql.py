"""Generic per-connection SQL endpoint mounting and envelope encoding.

Implements the optional REST surface of the SQL subsystem: one ``POST``
route per connection that opted in with ``sql_endpoint.enabled`` **and** an
explicit ``sql_endpoint.auth`` value. The request body only admits
``{sql, roles?, parameters?, limit?, offset?}`` — backend settings are rejected
by schema — and the response is the single :class:`SqlQueryResult` envelope
encoded in one pass by a module-level ``msgspec`` encoder.

Roles are bound to the authenticated identity: when the configured
authentication mechanism binds roles to the caller, the effective roles are the
ones that identity holds intersected with the allowlist, and the body ``roles``
can only narrow them.  The endpoint never learns which mechanism that was.

Errors reuse the framework standard body (``code``/``message``/``trace_id``)
through :class:`~loom.rest.errors.HttpErrorMapper`, exactly as the router
runtime does.
"""

from __future__ import annotations

import base64
import logging
from collections.abc import Callable, Coroutine
from http import HTTPStatus
from ipaddress import IPv4Address, IPv6Address
from typing import Any

import msgspec
from fastapi import FastAPI, HTTPException
from starlette.requests import Request
from starlette.responses import Response

from loom.core.errors import BODY_FIELD, CodedError, RuleViolationError
from loom.core.identity import current_identity
from loom.core.log_names import LogField
from loom.core.model import LoomFrozenStruct
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresKey
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.core.tracing import get_trace_id
from loom.http.asgi import (
    MALFORMED_BODY_ERRORS,
    HttpErrorResponse,
    RequestBodyLimit,
)
from loom.rest.auth.abc import Authenticator
from loom.rest.errors import HttpErrorMapper
from loom.rest.event import RestEvent, RestKey
from loom.rest.fastapi._errors import http_exception_of, internal_error_response
from loom.rest.fastapi.response import MsgspecJSONResponse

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


def _encode_exotic(obj: Any) -> str:
    """Encode backend types msgspec does not handle natively.

    msgspec natively covers datetime/date/UUID/Decimal; this hook adds
    IPv4/IPv6 → str, bytes → base64, and a documented ``str()`` fallback so an
    exotic backend type never produces a bodyless 500.
    """
    if isinstance(obj, (IPv4Address, IPv6Address)):
        return str(obj)
    if isinstance(obj, bytes):
        return base64.b64encode(obj).decode("ascii")
    return str(obj)


_REQUEST_DECODER = msgspec.json.Decoder(_SqlQueryRequest)
_RESULT_ENCODER = msgspec.json.Encoder(enc_hook=_encode_exotic)


class _SqlJSONResponse(MsgspecJSONResponse):
    """Envelope response encoded once by the module-level SQL encoder."""

    def render(self, content: object) -> bytes:
        """Encode *content* to JSON bytes in a single pass."""
        return _RESULT_ENCODER.encode(content)


def _invalid_request(field: str, message: str) -> HTTPException:
    """Build a 422 with the framework standard error body."""
    return http_exception_of(_error_mapper.response_for(RuleViolationError(field, message)))


def _decode_request(body: bytes, connection: SqlConnectionConfig) -> _SqlQueryRequest:
    """Decode and validate the request body at the input edge."""
    try:
        query = _REQUEST_DECODER.decode(body)
    except msgspec.ValidationError as exc:
        raise _invalid_request(BODY_FIELD, str(exc)) from exc
    except MALFORMED_BODY_ERRORS as exc:
        raise http_exception_of(HttpErrorResponse.malformed_body()) from exc
    if not connection.admits_statement(query.sql):
        raise _invalid_request(
            "sql", f"SQL statement exceeds max_sql_bytes ({connection.max_sql_bytes})"
        )
    return query


def _make_sql_handler(
    service: SqlQueryService,
    name: str,
    connection: SqlConnectionConfig,
    *,
    path: str,
    roles_bound: bool,
    observability: Observability,
) -> Callable[[Request], Coroutine[Any, Any, Response]]:
    """Build the async handler serving SQL queries for one connection.

    The roles are resolved before the span opens, so a refused request opens
    none: through the caller's identity when *roles_bound*, else from the body
    alone. The service checks them again as the last barrier.
    """
    handler_name = f"execute_sql_{name}"
    body_limit = RequestBodyLimit(connection.max_sql_bytes + _BODY_OVERHEAD_BYTES)

    async def _handler(request: Request) -> Response:
        try:
            body = await body_limit.read(request)
            if body is None:
                too_large = HttpErrorResponse.payload_too_large(body_limit.max_bytes)
                raise http_exception_of(too_large)
            query = _decode_request(body, connection)
            identity = current_identity()
            requested = (
                connection.roles_for_identity(name, identity, query.roles)
                if roles_bound
                else query.roles
            )
            roles = connection.roles_for_system(name, requested)
            with observability.span(
                Scope.USE_CASE,
                handler_name,
                trace_id=get_trace_id(),
                route=path,
                method="POST",
                status_code=int(HTTPStatus.OK),
                read_only=connection.readonly,
                roles=",".join(roles),
                mechanism=identity.mechanism,
            ):
                result = await service.execute(
                    query.sql,
                    connection=name,
                    roles=requested,
                    parameters=query.parameters,
                    limit=query.limit,
                    offset=query.offset,
                )
            return _SqlJSONResponse(content=result)
        except HTTPException:
            raise
        except CodedError as exc:
            response = _error_mapper.response_for(exc)
            http_error = http_exception_of(response)
            if response.status >= HTTPStatus.INTERNAL_SERVER_ERROR:
                _logger.error(
                    RestEvent.SQL_ENDPOINT_FAILED,
                    extra={StoresKey.CONNECTION: name},
                    exc_info=exc,
                )
            raise http_error from exc
        except Exception:
            _logger.exception(RestEvent.SQL_ENDPOINT_UNHANDLED, extra={StoresKey.CONNECTION: name})
            return internal_error_response()

    _handler.__name__ = handler_name
    return _handler


def _mount_endpoint(
    app: FastAPI,
    *,
    service: SqlQueryService,
    name: str,
    connection: SqlConnectionConfig,
    authenticator: Authenticator | None,
    observability: Observability,
) -> None:
    """Register the POST route for *name* and emit the startup WARNING.

    ``create_app`` refuses an unbound multi-role connection earlier, but the
    route becomes reachable here, so every composition root, including a
    manual one, meets the same refusal.

    Raises:
        ConfigError: When the connection allows several roles but no mechanism
            binds them to the caller identity.
    """
    endpoint = connection.sql_endpoint
    connection.require_identity_binding(name, authenticator)
    bound_mechanism = connection.bound_mechanism(authenticator)
    path = endpoint.mount_path(name)
    app.add_api_route(
        path,
        _make_sql_handler(
            service,
            name,
            connection,
            path=path,
            roles_bound=bound_mechanism is not None,
            observability=observability,
        ),
        methods=["POST"],
        include_in_schema=endpoint.include_in_schema,
    )
    _logger.warning(
        RestEvent.SQL_ENDPOINT_MOUNTED,
        extra={
            LogField.HTTP_ROUTE: path,
            StoresKey.CONNECTION: name,
            RestKey.ROLES_BOUND: bound_mechanism is not None,
        },
    )


def mount_sql_endpoints(
    app: FastAPI,
    *,
    service: SqlQueryService,
    config: SqlConfig,
    authenticator: Authenticator | None = None,
    observability: Observability | None = None,
) -> None:
    """Mount one generic SQL endpoint per opted-in connection.

    Only connections with ``sql_endpoint.enabled`` and an explicit
    ``sql_endpoint.auth`` mount a route (double opt-in); every
    mounted endpoint is announced with a WARNING carrying its
    security-relevant state. Connections without endpoint expose no HTTP
    surface at all.

    Args:
        app: FastAPI application to mount the routes on.
        service: Policy-applying SQL query service shared by every endpoint.
        config: Parsed ``sql:`` section with the named connections.
        authenticator: Mechanism authenticating callers of the application.
            Its ``provides_roles`` flag decides whether roles are bound to the
            identity; ``None`` (or a mechanism binding no role) means no
            binding, and the endpoint is then single-role by config.
        observability: Runtime emitting one span per request, with the
            same labels the router runtime uses. ``None`` falls back to a
            no-op runtime.

    Example::

        service = SqlQueryService(executors=executors, config=sql_config)
        mount_sql_endpoints(app, service=service, config=sql_config)
    """
    runtime = observability if observability is not None else Observability.noop()
    for name in config.mounted_endpoints():
        _mount_endpoint(
            app,
            service=service,
            name=name,
            connection=config.connections[name],
            authenticator=authenticator,
            observability=runtime,
        )
