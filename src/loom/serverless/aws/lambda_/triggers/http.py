"""Serve a loom application from AWS Lambda behind API Gateway: an ``http`` trigger.

Install the ``lambda`` extra. The entry point changes one line::

    handler = create_app("config.yaml", runtime=LambdaRuntime())

The recipe is the FastAPI runtime's, so the configuration, the authentication,
discovery and the CRUD gating have one source of truth. The transport is a bare
Starlette application with one route per compiled route, reusing FastAPI's error
handlers and the router runtime: a response matches the FastAPI one by
construction, without FastAPI's routing or its OpenAPI.
"""

from __future__ import annotations

import dataclasses
import functools
from collections.abc import Callable, Mapping
from typing import Any

from fastapi.exceptions import RequestValidationError
from mangum import Mangum
from pydantic import TypeAdapter, ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from loom.composition import Application, LoopHost, Project, Recipe
from loom.core.config import ConfigSection
from loom.core.logger import LogRuntime
from loom.core.observability.observability import Observability
from loom.core.stores import LAMBDA_PROFILE
from loom.core.stores.sql import SqlConfig
from loom.rest.auth import Authenticator
from loom.rest.compiler import CompiledRoute
from loom.rest.fastapi._errors import register_error_handlers
from loom.rest.fastapi._exclusions import verify_exclusion_paths
from loom.rest.fastapi.app import CompiledApi
from loom.rest.fastapi.router import (
    _ResolvedRoute,
    _RouteHandler,
    path_param_annotation,
)
from loom.rest.fastapi.runtime import RestDeclaration
from loom.serverless.aws.lambda_._refusals import COMPONENT, LambdaUnservedConfigError
from loom.serverless.aws.lambda_.interfaces import http_function

_PATH_LOCATION = "path"


class _RouteEndpoint:
    """Validates the path parameters of one route as FastAPI does, then runs it."""

    def __init__(
        self, compiled: CompiledRoute, api: CompiledApi, observability: Observability
    ) -> None:
        self._compiled = compiled
        runtime = _ResolvedRoute.from_compiled_route(compiled)
        self._handler = _RouteHandler(runtime, api.factory, api.executor, observability)
        param_types = dict(compiled.execute_param_types)
        self._coercers: dict[str, TypeAdapter[Any]] = {
            name: TypeAdapter(path_param_annotation(name, param_types))
            for name in runtime.path_params
        }

    def as_route(self) -> Route:
        """Build the Starlette route, keeping bare placeholders for FastAPI-style errors."""
        method = self._compiled.route.method.upper()
        route = Route(self._compiled.full_path, self.handle, methods=[method])
        route.methods = {method}
        return route

    async def handle(self, request: Request) -> Response:
        """Answer *request*.

        Raises:
            RequestValidationError: Listing every path parameter that fails,
                each at ``("path", name)``.
        """
        return await self._handler(request, **self._path_kwargs(request.path_params))

    def _path_kwargs(self, raw: Mapping[str, Any]) -> dict[str, Any]:
        values: dict[str, Any] = {}
        errors: list[dict[str, Any]] = []
        for name, coercer in self._coercers.items():
            try:
                values[name] = coercer.validate_python(raw[name])
            except ValidationError as exc:
                errors.extend(
                    {**error, "loc": (_PATH_LOCATION, name, *error["loc"])}
                    for error in exc.errors(include_url=False)
                )
        if errors:
            raise RequestValidationError(errors)
        return values


class LambdaHTTPHandler:
    """Serve a Starlette application to API Gateway events, keeping its application open.

    Built during the execution environment's Init (a module-level
    ``handler = create_app(...)``): it opens the application, with its startup
    checks, on a :class:`~loom.composition.LoopHost` and leaves it open across
    warm invocations. A failure to open propagates, so the execution
    environment fails its Init.

    Each call translates one event with Mangum, its ASGI lifespan off, on that
    same loop: a request runs in a task of its own, with its own identity,
    trace id and unit of work.

    Args:
        app: The application serving the requests.
        application: The composed application the requests run against.
    """

    def __init__(self, app: Starlette, application: Application) -> None:
        host = LoopHost(application)
        self._mangum = Mangum(app, lifespan="off")
        host.start()
        self._host = host

    @classmethod
    def compose(
        cls, project: Project, function: str | None, authenticator: Authenticator | None
    ) -> tuple[Recipe, Callable[[Application], LambdaHTTPHandler]]:
        """The FastAPI recipe with the Lambda pool profile, and how to bind its application.

        Health, metrics, SQL endpoints, agent endpoints and OpenAPI are not
        served; a configuration declaring metrics or an SQL endpoint is refused.
        Agents are hosted for the use cases, reached through their markers.
        Left at their default, the authentication exclusions are therefore none:
        a route at ``/health`` or ``/docs`` requires a token. An explicit
        ``exclude_paths`` is honoured as written.

        Args:
            project: What the entry point composes from.
            function: The ``http`` function of ``lambda.functions`` served: its
                interfaces only, with its ``auth`` when it declares one; every
                interface when ``None``.
            authenticator: Custom authentication mechanism; requires
                ``custom: true`` in the authentication in effect.

        Raises:
            LambdaUnservedConfigError: When the configuration mounts an SQL
                endpoint.
            ConfigError: For any reason :meth:`~loom.rest.fastapi.runtime.RestDeclaration.compose`
                raises it.
        """
        sql = project.config.section_optional(ConfigSection.SQL, SqlConfig)
        mounted = sql.mounted_endpoints() if sql is not None else ()
        if mounted:
            raise LambdaUnservedConfigError(
                f"sql.connections.{mounted[0]}.sql_endpoint",
                f"{COMPONENT} does not mount SQL endpoints. Disable the endpoint "
                "(sql_endpoint.enabled: false) or serve it with FastAPIRuntime.",
            )
        served = http_function(project.config, function)
        recipe, declared = RestDeclaration.compose(
            project,
            authenticator=authenticator,
            serves_documentation=False,
            auth_section=served.auth_section,
            select_interfaces=served.select,
        )
        recipe = dataclasses.replace(
            recipe,
            profile=LAMBDA_PROFILE,
            agents=True,
            agent_endpoints=False,
            log_runtime=LogRuntime.LAMBDA,
            pool_metrics=None,
        )
        return recipe, functools.partial(cls.from_declaration, declared)

    @classmethod
    def from_declaration(
        cls, declared: RestDeclaration, application: Application
    ) -> LambdaHTTPHandler:
        """Mount the configured HTTP application and open it for requests."""
        api = CompiledApi.from_kernel(application.kernel, declared.routes)
        app = Starlette(
            routes=[
                _RouteEndpoint(compiled, api, application.observability).as_route()
                for compiled in api.routes
            ]
        )
        register_error_handlers(app)
        declared.mount_request_stack(app)
        verify_exclusion_paths(app, declared.auth.exclude_paths)
        return cls(app, application)

    def __call__(self, event: dict[str, Any], context: Any) -> dict[str, Any]:
        """Answer one API Gateway HTTP API event once the inline jobs it dispatched have run."""
        self._host.make_current()
        response: dict[str, Any] = self._mangum(event, context)
        self._host.wait_until_idle()
        return response

    def close(self) -> None:
        """Close the application and its loop, from a shutdown hook or a test; idempotent.

        Raises:
            Exception: The failure to close the application; the loop is
                closed all the same.
        """
        self._host.close()
