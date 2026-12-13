"""Router runtime — binds CompiledRoute records to a FastAPI application.

Builds one handler at startup per
:class:`~loom.rest.compiler.CompiledRoute`.  Each handler:

1. In an application that authenticates, a route not declared ``public``
   first verifies its caller
   (:meth:`~loom.http.auth.middleware.RequestCaller.identity_for`), answering
   ``401`` or ``503`` before it reads anything else.
2. Extracts path parameters from ``request.path_params`` (populated by
   Starlette's routing layer from the URL).
3. Decodes the query string: a ``Query()`` parameter accepts exactly its
   declared names (``400 unsupported_query`` for an unknown or repeated one,
   ``400 query_validation`` for a bad value), then ``profile`` and a
   ``QuerySpec``.
4. Reads the raw request body and decodes it with ``msgspec.json.decode``,
   answering ``400`` when it is empty, not well-formed JSON or nested too
   deeply to decode, and ``422`` when it is not a JSON object.
5. Builds the :class:`~loom.core.use_case.use_case.UseCase` instance via the
   :class:`~loom.core.use_case.factory.UseCaseFactory`, only once the request
   parameters are valid.
6. Drives execution through :class:`~loom.core.engine.executor.UseCaseExecutor`.
7. Returns a :class:`~loom.http.fastapi.response.MsgspecJSONResponse`: a
   :class:`~loom.core.use_case.Created` result answers ``201`` with its
   ``value``, any other result the route's ``status_code``.

Each handler's ``__signature__`` exposes the route's path parameters, so
FastAPI validates and documents them in OpenAPI. Path params, status codes and
tags come from the ``CompiledRoute`` produced at startup.
"""

from __future__ import annotations

import inspect
import logging
import re
import typing
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from http import HTTPStatus
from typing import Any, Protocol, cast, runtime_checkable

import msgspec
from fastapi import FastAPI, HTTPException
from starlette.datastructures import QueryParams
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import BODY_FIELD, BoundaryValidationError, CodedError, Forbidden
from loom.core.errors.codes import ErrorCode
from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.core.logger.subject import SubjectHasher
from loom.core.model import LoomType, loom_type, msgspec_type
from loom.core.model.inference import Annotation
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.stores.repository.query import (
    FilterGroup,
    FilterOp,
    FilterSpec,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.core.tracing import get_trace_id
from loom.core.use_case.factory import UseCaseFactory
from loom.core.use_case.outcome import Created
from loom.http.asgi import MALFORMED_BODY_ERRORS, BodyTooLarge, HttpErrorResponse
from loom.http.auth.middleware import RequestCaller
from loom.http.errors import HttpErrorMapper
from loom.http.event import HttpEvent
from loom.http.fastapi.response import MsgspecJSONResponse
from loom.http.fastapi.rest.openapi import QUERY_SPEC_PARAMETER_NAMES, RouteOpenAPI
from loom.rest.compiler import CompiledRoute
from loom.rest.constants import QueryParam

_logger = logging.getLogger(__name__)
_error_mapper = HttpErrorMapper()

_DEFAULT_PAGE = 1
_MAX_OFFSET = 2**63 - 1
_PAGE_TOO_FAR_MESSAGE = "Page is beyond the largest offset a query can skip."
_NOT_AUTHORIZED_MESSAGE = "You are not authorized to access this route."
_UNSUPPORTED_QUERY_MESSAGE = (
    "The request has a query parameter this route does not accept, or one given twice."
)
_INVALID_PROFILE_MESSAGE = "Not a profile this route allows."
_NOT_AN_OBJECT_MESSAGE = "Request body must be a JSON object"
_unsupported_query = partial(CodedError, code=ErrorCode.UNSUPPORTED_QUERY)


@runtime_checkable
class _CallerRefusal(Protocol):
    """A failure outside :class:`CodedError` that may stand for a denial of its caller.

    :class:`~loom.ai.errors.AgentRunError` is one, matched by shape so a
    route never imports the AI pillar.
    """

    def refusal_for(self, caller: Identity) -> CodedError | None:
        """Return the core denial this failure stands for, or ``None``."""
        ...


_RESERVED_QUERY_KEYS = frozenset((*QUERY_SPEC_PARAMETER_NAMES, QueryParam.PROFILE))
_FILTER_OP_VALUES = frozenset(item.value for item in FilterOp)


def _normalize_field_name(value: str) -> str:
    if any(char.isupper() for char in value):
        value = re.sub(r"([a-z\d])([A-Z])", r"\1_\2", value)
        return re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", "_", value).lower()
    return value


@dataclass(frozen=True, slots=True)
class _QueryDecoder:
    """Decode query fields and issue boundary failures with the query error code."""

    target: LoomType

    def decode(self, values: Mapping[str, str]) -> Any:
        try:
            return self.target.from_query(values)
        except BoundaryValidationError as exc:
            raise BoundaryValidationError(
                exc.message, exc.violations, code=ErrorCode.QUERY_VALIDATION
            ) from exc


@dataclass(frozen=True, slots=True)
class _FilterValues:
    """Refuses filters the route does not allow and types the values of the others.

    ``decoder`` validates one struct field per filterable column.
    ``text_columns`` are the filterable columns annotated ``str``.
    """

    decoder: _QueryDecoder
    columns: frozenset[str]
    text_columns: frozenset[str]

    @classmethod
    def from_fields(cls, fields: Sequence[tuple[str, Any]]) -> _FilterValues:
        """Compile the route's filter decoder from its declared columns and annotations."""
        struct = msgspec.defstruct(
            "FilterValues", [(column, annotation, None) for column, annotation in fields]
        )
        return cls(
            decoder=_QueryDecoder(msgspec_type(struct)),
            columns=frozenset(column for column, _ in fields),
            text_columns=frozenset(
                column
                for column, annotation in fields
                if Annotation(annotation).without_optional is str
            ),
        )

    def parse(self, query_params: QueryParams) -> list[FilterSpec]:
        """Read the filters of a query and validate their operators and values."""
        filters: list[FilterSpec] = []
        for key, raw_value in query_params.items():
            if key in _RESERVED_QUERY_KEYS:
                continue

            parts = [part for part in key.split("__") if part]
            if not parts:
                continue

            maybe_op = parts[-1].lower()
            if maybe_op in _FILTER_OP_VALUES:
                op = FilterOp(maybe_op)
                field_parts = parts[:-1]
            else:
                op = FilterOp.EQ
                field_parts = parts

            if not field_parts:
                raise HTTPException(
                    status_code=HTTPStatus.BAD_REQUEST, detail=f"Invalid filter field: {key!r}."
                )
            field = ".".join(_normalize_field_name(part) for part in field_parts)

            value = self.convert(field, op, raw_value)
            filters.append(FilterSpec(field=field, op=op, value=value))
        return filters

    def convert(self, field: str, op: FilterOp, raw: str) -> Any:
        """Return the filter value of *op* on *field*, typed by the field.

        Raises:
            CodedError: ``unsupported_query`` when the route does not declare
                *field* filterable, for ``exists`` and ``not_exists``, and for
                ``like`` or ``ilike`` on a column that is not text.
            BoundaryValidationError: ``query_validation`` when a value does
                not satisfy the field's type.
        """
        if field not in self.columns:
            raise _unsupported_query(f"Filtering on field {field!r} is not allowed by this route.")
        if op in _RELATION_OPS:
            raise _unsupported_query(f"Operator {op.value!r} is not supported by this route.")
        if op in _PATTERN_OPS and field not in self.text_columns:
            raise _unsupported_query(f"Operator {op.value!r} applies to text fields only.")
        if op not in _TYPED_OPS:
            return raw
        if op is FilterOp.IN:
            return [self._typed(field, item) for item in raw.split(",") if item != ""]
        return self._typed(field, raw)

    def _typed(self, field: str, text: str) -> Any:
        return getattr(self.decoder.decode({field: text}), field)


_RELATION_OPS = frozenset((FilterOp.EXISTS, FilterOp.NOT_EXISTS))
_PATTERN_OPS = frozenset((FilterOp.LIKE, FilterOp.ILIKE))
_TYPED_OPS = frozenset(
    (FilterOp.EQ, FilterOp.NE, FilterOp.GT, FilterOp.GTE, FilterOp.LT, FilterOp.LTE, FilterOp.IN)
)


def _positive_int(query_params: QueryParams, name: str, default: int) -> int:
    """Read a positive integer query parameter, refusing anything else.

    A non-numeric value is a client error.
    """
    raw = query_params.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=HTTPStatus.BAD_REQUEST,
            detail=f"Query parameter {name!r} must be an integer, got {raw!r}.",
        ) from exc
    if value < 1:
        raise HTTPException(
            status_code=HTTPStatus.BAD_REQUEST,
            detail=f"Query parameter {name!r} must be greater than or equal to 1.",
        )
    return value


@dataclass(frozen=True, slots=True)
class _DeclaredQuery:
    param_name: str
    accepted: frozenset[str]
    profiles: frozenset[str]
    decoder: _QueryDecoder

    def decode(self, query_params: QueryParams) -> Any:
        """Build the typed query, refusing a key the route does not accept or repeats.

        ``profile`` is accepted only under the condition OpenAPI publishes it:
        the route exposes it and ``execute`` declares an annotated ``profile``
        parameter, and only with one of the route's allowed profiles;
        :meth:`RouteBinding._profile` then selects it.

        Raises:
            CodedError: ``unsupported_query`` for an unknown or repeated key.
            BoundaryValidationError: ``query_validation`` when a value does
                not satisfy its field.
        """
        keys = [key for key, _ in query_params.multi_items()]
        if len(set(keys)) != len(keys) or not self.accepted.issuperset(keys):
            raise _unsupported_query(_UNSUPPORTED_QUERY_MESSAGE)
        profile = query_params.get(QueryParam.PROFILE)
        if profile is not None and profile not in self.profiles:
            raise BoundaryValidationError(
                _INVALID_PROFILE_MESSAGE,
                ((QueryParam.PROFILE, _INVALID_PROFILE_MESSAGE),),
                code=ErrorCode.QUERY_VALIDATION,
            )
        return self.decoder.decode(
            {key: value for key, value in query_params.items() if key != QueryParam.PROFILE}
        )


@dataclass(frozen=True, slots=True)
class RouteBinding:
    """Per-route facts resolved once at startup and read on every request.

    ``is_locked`` is the route's lock: in an application that
    authenticates, a route not declared ``public`` refuses an anonymous caller.
    """

    compiled_route: CompiledRoute
    use_case_type: type[Any]
    accepts_profile_param: bool
    query_param_name: str | None
    has_input_binding: bool
    declared_query: _DeclaredQuery | None
    filter_values: _FilterValues
    is_locked: bool

    @classmethod
    def from_compiled_route(
        cls, compiled_route: CompiledRoute, *, authenticates: bool
    ) -> RouteBinding:
        """Resolve the request-time facts of one compiled route.

        Args:
            compiled_route: The route to serve.
            authenticates: Whether the application verifies its callers.
        """
        uc_type = compiled_route.route.use_case
        plan = getattr(uc_type, "__execution_plan__", None)
        query_binding = plan.query_binding if plan is not None else None
        declared_query = None
        if query_binding is not None:
            accepted = {field.name for field in compiled_route.query_fields}
            if compiled_route.effective_expose_profile and compiled_route.signature.annotates(
                QueryParam.PROFILE
            ):
                accepted.add(QueryParam.PROFILE)
            declared_query = _DeclaredQuery(
                param_name=query_binding.name,
                accepted=frozenset(accepted),
                profiles=frozenset(compiled_route.effective_allowed_profiles),
                decoder=_QueryDecoder(loom_type(query_binding.query_type)),
            )
        query_param_name = next(
            (
                parameter.name
                for parameter in compiled_route.signature.parameters
                if Annotation(parameter.annotation).admits(QuerySpec)
            ),
            None,
        )
        return cls(
            compiled_route=compiled_route,
            use_case_type=uc_type,
            accepts_profile_param=compiled_route.signature.declares(QueryParam.PROFILE),
            query_param_name=query_param_name,
            has_input_binding=plan is not None and plan.input_binding is not None,
            declared_query=declared_query,
            filter_values=_FilterValues.from_fields(compiled_route.filter_fields),
            is_locked=authenticates and not compiled_route.route.public,
        )

    def request_name(self) -> str:
        """Return the keyword FastAPI passes the request under.

        It is ``request``, underscored until no path parameter has the name,
        so a placeholder named ``request`` still reaches ``execute``.
        """
        taken = {parameter.name for parameter in self.compiled_route.path_parameters}
        name = "request"
        while name in taken:
            name = f"_{name}"
        return name

    def signature(self) -> inspect.Signature:
        """Expose the request plus every path parameter so FastAPI validates them."""
        sig_params = [
            inspect.Parameter(
                self.request_name(), inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=Request
            )
        ]
        sig_params.extend(
            inspect.Parameter(
                parameter.name,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=parameter.validates_as,
            )
            for parameter in self.compiled_route.path_parameters
        )
        return inspect.Signature(sig_params, return_annotation=Response)

    def lock(self, route: Route) -> None:
        """Lock *route*, the one serving this binding, when it requires a caller.

        The lock answers before the route resolves its path parameters,
        query or body (:meth:`~loom.http.auth.middleware.RequestCaller.locked_app`).
        """
        if self.is_locked:
            route.app = RequestCaller.locked_app(route.app, self.compiled_route.full_path)

    async def identity(self, request: Request) -> Identity:
        """Return the identity the route runs as: the caller its lock kept, where it has one.

        Raises:
            Unauthenticated: When the route requires a caller and the request
                verifies none.
            AuthenticationUnavailable: When the route requires a caller and
                the mechanism cannot decide right now.
        """
        return await RequestCaller.from_scope(request.scope).identity_for(
            self.compiled_route.full_path, is_locked=self.is_locked
        )

    def params(self, request: Request, path_values: Mapping[str, Any]) -> dict[str, Any]:
        """Return the ``execute`` parameters the request binds."""
        params: dict[str, Any] = {
            parameter.name: path_values[parameter.name]
            for parameter in self.compiled_route.path_parameters
        }
        if self.declared_query is not None:
            params[self.declared_query.param_name] = self.declared_query.decode(
                request.query_params
            )
        selected_profile = self._profile(request)
        if self.accepts_profile_param:
            params["profile"] = selected_profile
        if self.query_param_name is not None:
            params[self.query_param_name] = self._query_spec(request.query_params)
        return params

    async def payload(self, request: Request) -> dict[str, Any] | None:
        """Return the decoded JSON object, or ``None`` when the route takes no input.

        The 400 and 422 messages are fixed, so the offending input is never echoed.

        Raises:
            HTTPException: ``400`` when the body is empty, not well-formed UTF-8
                JSON, or nested too deeply to decode.
            BoundaryValidationError: When the body is well-formed JSON but not an
                object.
        """
        if not self.has_input_binding:
            return None
        body = await request.body()
        try:
            payload = msgspec.json.decode(body)
        except MALFORMED_BODY_ERRORS as exc:
            raise HttpErrorResponse.malformed_body().to_exception(HTTPException) from exc
        if not isinstance(payload, dict):
            raise BoundaryValidationError(
                _NOT_AN_OBJECT_MESSAGE, ((BODY_FIELD, _NOT_AN_OBJECT_MESSAGE),)
            )
        return payload

    def _profile(self, request: Request) -> str:
        """Return the profile the request runs under, refusing values the route bans."""
        compiled_route = self.compiled_route
        requested = request.query_params.get(QueryParam.PROFILE)
        if requested is None:
            return compiled_route.effective_profile_default

        if not compiled_route.effective_expose_profile:
            raise HTTPException(
                status_code=HTTPStatus.BAD_REQUEST,
                detail="Query parameter 'profile' is not allowed for this route.",
            )

        allowed = compiled_route.effective_allowed_profiles
        if allowed and requested not in allowed:
            raise HTTPException(
                status_code=HTTPStatus.BAD_REQUEST,
                detail=(f"Invalid profile {requested!r}. Allowed: {', '.join(allowed)}"),
            )
        return requested

    def _parse_pagination_mode(self, raw: str | None, cursor: str | None) -> PaginationMode:
        default_mode = self.compiled_route.effective_pagination_mode
        if not self.compiled_route.effective_allow_pagination_override:
            if raw is not None and raw.lower() != default_mode.value:
                raise HTTPException(
                    status_code=HTTPStatus.BAD_REQUEST,
                    detail=(
                        "Query parameter 'pagination' cannot override this route's "
                        f"default mode ({default_mode.value!r})."
                    ),
                )
            if cursor is not None and default_mode is PaginationMode.OFFSET:
                raise HTTPException(
                    status_code=HTTPStatus.BAD_REQUEST,
                    detail=(
                        "Cursor parameters are not allowed when pagination mode "
                        "is fixed to 'offset'."
                    ),
                )
            return default_mode

        if raw is None:
            if cursor is not None:
                return PaginationMode.CURSOR
            return default_mode
        try:
            return PaginationMode(raw.lower())
        except ValueError as exc:
            raise HTTPException(
                status_code=HTTPStatus.BAD_REQUEST,
                detail=f"Invalid pagination mode: {raw!r}.",
            ) from exc

    def _parse_sort(self, sort_field: str | None, direction_raw: str) -> SortSpec | None:
        """Read ``sort`` and ``direction``, requiring the route to allow the column.

        The refusal is the same whether or not the column exists, so it does not
        reveal the model's columns.
        """
        direction = direction_raw.upper()
        if direction not in {"ASC", "DESC"}:
            raise HTTPException(
                status_code=HTTPStatus.BAD_REQUEST, detail="direction must be 'ASC' or 'DESC'."
            )
        if not sort_field:
            return None
        field = _normalize_field_name(sort_field)
        if field not in self.compiled_route.sort_fields:
            raise _unsupported_query(
                f"Sorting on field {sort_field!r} is not allowed by this route."
            )
        return SortSpec(field=field, direction=typing.cast(Any, direction))

    def _query_spec(self, query_params: QueryParams) -> QuerySpec:
        compiled_route = self.compiled_route
        page = _positive_int(query_params, QueryParam.PAGE, _DEFAULT_PAGE)
        limit = compiled_route.clamp_limit(
            _positive_int(query_params, QueryParam.LIMIT, compiled_route.default_limit)
        )
        if (page - 1) * limit > _MAX_OFFSET:
            raise BoundaryValidationError(
                _PAGE_TOO_FAR_MESSAGE,
                ((QueryParam.PAGE, _PAGE_TOO_FAR_MESSAGE),),
                code=ErrorCode.QUERY_VALIDATION,
            )
        after = query_params.get(QueryParam.AFTER)
        cursor = after if after is not None else query_params.get(QueryParam.CURSOR)
        pagination = self._parse_pagination_mode(
            query_params.get(QueryParam.PAGINATION),
            cursor,
        )
        sort = self._parse_sort(
            query_params.get(QueryParam.SORT),
            query_params.get(QueryParam.DIRECTION, "ASC"),
        )
        filters = self.filter_values.parse(query_params)
        return QuerySpec(
            filters=FilterGroup(filters=tuple(filters)) if filters else None,
            sort=() if sort is None else (sort,),
            pagination=pagination,
            limit=limit,
            page=page,
            cursor=cursor,
        )


class RouteHandler:
    """Request handler of one compiled route, served by the FastAPI and Lambda transports.

    Verifies the caller where the route requires one, authorizes it, binds
    the request, runs the use case and answers; a failure becomes the
    response the caller sees.

    Args:
        binding: Request-time facts of the route.
        factory: Factory used to construct the use-case instance per request.
        executor: Executor that drives the use-case pipeline.
        observability: Runtime that opens one span per request.
    """

    def __init__(
        self,
        binding: RouteBinding,
        factory: UseCaseFactory,
        executor: UseCaseExecutor,
        observability: Observability,
    ) -> None:
        self._binding = binding
        self._factory = factory
        self._executor = executor
        self._observability = observability

    def _authorize(self, identity: Identity) -> None:
        """Require any declared role and audit a denial before refusing the request."""
        compiled_route = self._binding.compiled_route
        required_roles = compiled_route.effective_requires_roles
        route = compiled_route.full_path
        if not required_roles or any(identity.has_role(role) for role in required_roles):
            return
        _logger.warning(
            HttpEvent.AUTHORIZATION_DENIED,
            extra={
                LogField.HTTP_ROUTE: route,
                **SubjectHasher.installed().fields(identity.subject),
            },
        )
        raise Forbidden(_NOT_AUTHORIZED_MESSAGE)

    def endpoint(self) -> Callable[..., Awaitable[Response]]:
        """Coroutine function serving this route, named and typed for FastAPI.

        Returns:
            An ``async def`` with the route's signature and a
            ``handle_<UseCase>`` name.
        """

        request_name = self._binding.request_name()

        async def endpoint(**values: Any) -> Response:
            request = values.pop(request_name)
            return await self(request, values)

        served: Any = endpoint
        served.__signature__ = self._binding.signature()
        served.__name__ = f"handle_{self._binding.use_case_type.__name__}"
        return endpoint

    async def __call__(self, request: Request, path_values: Mapping[str, Any]) -> Response:
        """Serve one request whose path bound *path_values*, keyed by placeholder name.

        Raises:
            HTTPException: For refusals, mapped loom errors and caller
                denials of an agent run included.
            BodyTooLarge: When the body exceeds the configured limit.
        """
        try:
            return await self._execute(request, path_values)
        except HTTPException:
            raise
        except BodyTooLarge:
            raise
        except CodedError as exc:
            raise _error_mapper.response_for(exc).to_exception(HTTPException) from exc
        except Exception:
            _logger.exception(
                HttpEvent.REQUEST_UNHANDLED,
                extra={
                    LogField.USE_CASE: self._binding.use_case_type.__name__,
                    LogField.HTTP_ROUTE: self._binding.compiled_route.full_path,
                },
            )
            return MsgspecJSONResponse.internal_error()

    async def _execute(self, request: Request, path_values: Mapping[str, Any]) -> Response:
        binding = self._binding
        compiled_route = binding.compiled_route
        status_code = compiled_route.route.status_code
        identity = await binding.identity(request)
        with self._observability.span(
            Scope.USE_CASE,
            binding.use_case_type.__name__,
            trace_id=get_trace_id(),
            route=compiled_route.full_path,
            method=compiled_route.route.method.upper(),
            status_code=status_code,
            read_only=compiled_route.read_only,
        ):
            self._authorize(identity)
            params = binding.params(request, path_values)
            payload = await binding.payload(request)
            try:
                result = await self._executor.run(
                    binding.use_case_type,
                    factory=self._factory,
                    params=params,
                    payload=payload,
                    read_only=compiled_route.read_only,
                    identity=identity,
                )
            except Exception as exc:
                refusal = exc.refusal_for(identity) if isinstance(exc, _CallerRefusal) else None
                if refusal is None:
                    raise
                raise refusal from exc
        if isinstance(result, Created):
            return MsgspecJSONResponse.from_created(result)
        return MsgspecJSONResponse(content=result, status_code=status_code)


class FastAPIRouter:
    """Bind the compiled routes and their dependencies to a FastAPI application.

    Args:
        app: The application the routes are added to.
        factory: Builds the use case of each request.
        executor: Drives the use-case pipeline.
        observability: Runtime that opens one span per request.
        authenticates: Whether *app* verifies its callers.
    """

    def __init__(
        self,
        app: FastAPI,
        factory: UseCaseFactory,
        executor: UseCaseExecutor,
        observability: Observability,
        *,
        authenticates: bool,
    ) -> None:
        self._app = app
        self._factory = factory
        self._executor = executor
        self._observability = observability
        self._authenticates = authenticates

    def mount(self, compiled_routes: Sequence[CompiledRoute]) -> dict[str, Any]:
        """Register routes in order and return their shared OpenAPI components."""
        component_registry: dict[str, Any] = {}

        for cr in compiled_routes:
            binding = RouteBinding.from_compiled_route(cr, authenticates=self._authenticates)
            handler = RouteHandler(binding, self._factory, self._executor, self._observability)
            schema = RouteOpenAPI(cr, component_registry)
            summary, description = schema.summary_and_description()
            request_body = schema.request_body()
            responses = schema.success_responses()

            openapi_extra: dict[str, Any] | None = None
            query_parameters = schema.query_parameters()
            if request_body is not None or query_parameters:
                openapi_extra = {}
                if request_body is not None:
                    openapi_extra["requestBody"] = request_body
                if query_parameters:
                    openapi_extra["parameters"] = query_parameters

            self._app.add_api_route(
                path=cr.full_path,
                endpoint=handler.endpoint(),
                methods=[cr.route.method.upper()],
                summary=summary,
                description=description,
                status_code=cr.route.status_code,
                tags=list(cr.interface_tags),
                responses=responses,
                openapi_extra=openapi_extra,
            )
            binding.lock(cast(Route, self._app.router.routes[-1]))

        return component_registry
