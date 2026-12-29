"""Serve a loom application from AWS Lambda behind API Gateway: an ``http`` trigger.

Install the ``lambda`` extra. The entry point changes one line::

    handler = create_app("config.yaml", runtime=LambdaRuntime())

Lambda HTTP runs the FastAPI REST stack through Mangum. It shares the FastAPI
runtime's recipe, route mount and request middleware, with OpenAPI and the
documentation endpoints disabled.
"""

from __future__ import annotations

import dataclasses
import functools
from collections.abc import Callable
from typing import Any

from mangum import Mangum
from starlette.applications import Starlette
from starlette.types import ASGIApp, Receive, Scope, Send

from loom.composition import Application, LoopHost, Project, Recipe
from loom.core.logger import LogRuntime
from loom.core.stores import LAMBDA_PROFILE
from loom.http.auth.middleware import VERIFIED_CLAIMS_SCOPE_KEY
from loom.http.fastapi.runtime import RestDeclaration
from loom.serverless.aws.lambda_._refusals import COMPONENT, LambdaUnservedConfigError
from loom.serverless.aws.lambda_.interfaces import HttpService


class _AuthorizerClaims:
    """Leaves on each request the claims API Gateway's JWT authorizer verified.

    Reads ``requestContext.authorizer.jwt.claims`` of an HTTP API payload 2.0;
    any other event reaches the application with none. In a REST API event
    ``authorizer`` holds whatever names a Lambda authorizer chose, ``jwt``
    among them.

    Args:
        app: The application serving the requests.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        event = scope["aws.event"]
        if event.get("version") == "2.0":
            authorizer = event["requestContext"].get("authorizer") or {}
            scope[VERIFIED_CLAIMS_SCOPE_KEY] = authorizer.get("jwt", {}).get("claims")
        await self._app(scope, receive, send)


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
        self._mangum = Mangum(_AuthorizerClaims(app), lifespan="off")
        host.start()
        self._host = host

    @classmethod
    def compose(
        cls, project: Project, service: str | None
    ) -> tuple[Recipe, Callable[[Application], LambdaHTTPHandler]]:
        """The FastAPI recipe with the Lambda pool profile, and how to bind its application.

        Health, metrics, SQL endpoints, agent endpoints, A2A and OpenAPI are not
        served; a configuration declaring metrics or an SQL endpoint is refused.
        Agents are hosted for the use cases, reached through their markers.
        Routes declared ``public`` answer without credentials and every other
        route verifies its caller, through the same route handler as FastAPI.

        Args:
            project: What the entry point composes from.
            service: The name of the ``http`` service served: its
                interfaces only, with its ``auth`` when it declares one; every
                interface when ``None``.

        Raises:
            LambdaUnservedConfigError: When the configuration mounts an SQL
                endpoint.
            ConfigError: For any reason :meth:`~loom.http.fastapi.runtime.RestDeclaration.compose`
                raises it.
        """
        sql = project.sql_config
        mounted = sql.mounted_endpoints() if sql is not None else ()
        if mounted:
            raise LambdaUnservedConfigError(
                f"sql.connections.{mounted[0]}.sql_endpoint",
                f"{COMPONENT} does not mount SQL endpoints. Disable the endpoint "
                "(sql_endpoint.enabled: false) or serve it with FastAPIRuntime.",
            )
        served = HttpService.from_config(project.config, service)
        recipe, declared = RestDeclaration.compose(
            project,
            auth_section=served.auth_section,
            select_interfaces=served.select,
            serves_login=served.login,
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
        app = declared.compile(application.kernel).mount_fastapi(
            observability=application.observability,
            openapi_url=None,
            docs_url=None,
            redoc_url=None,
        )
        declared.mount_request_stack(app, application.kernel.container)
        declared.mount_login(app)
        app.middleware_stack = app.build_middleware_stack()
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
