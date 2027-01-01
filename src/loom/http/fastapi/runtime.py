"""The FastAPI runtime: how an HTTP entry point composes and serves an application."""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, cast

import msgspec
from fastapi import FastAPI
from starlette.applications import Starlette
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import Response
from starlette.routing import Route

from loom.composition import (
    AiWiring,
    Application,
    CompositionErrorCode,
    CompositionStateError,
    Project,
    Recipe,
)
from loom.core.bootstrap.kernel import Kernel
from loom.core.checks import CheckRun, CheckScope
from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.di.container import LoomContainer
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import InvalidType, InvalidValue
from loom.core.introspection import (
    INTROSPECTION_STATE_ATTR,
    AppIntrospection,
    ContributorRef,
)
from loom.core.logger import LogRuntime
from loom.core.observability.config import PrometheusObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.observability.prometheus_loader import prometheus_island
from loom.core.plugins.optional import import_optional
from loom.core.stores import (
    SERVER_PROFILE,
    PoolMetricsSink,
)
from loom.core.stores.catalog import SQLALCHEMY_BACKEND
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.cursor import CURSORS_SECTION
from loom.core.stores.repository.query import PaginationMode
from loom.core.stores.sql import SqlConfig
from loom.core.use_case.factory import UseCaseFactory
from loom.http._asgi import DEFAULT_MAX_BODY_BYTES, BodySizeLimitMiddleware, TraceIdMiddleware
from loom.http._cors import CorsConfig
from loom.http.auth.config import RestAuthConfig
from loom.http.fastapi._auth.wiring import CustomRoutes, ResolvedAuth
from loom.http.fastapi._error_handlers import register_error_handlers
from loom.http.fastapi._health import HEALTH_PATH, HealthEndpoint
from loom.http.fastapi._rest.openapi import RouteOpenAPI
from loom.http.fastapi._rest.router import RouteBinding, RouteHandler
from loom.http.fastapi._sql.exposure import SqlExposure
from loom.http.login._origins import Origins
from loom.http.login.config import LoginConfig
from loom.http.middleware import RequestMiddleware
from loom.rest import _discovery
from loom.rest._compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest._selection import InterfaceCompilationError, RouteSelection
from loom.rest.checks import CHECKS, CUSTOM_ROUTE_CHECK
from loom.rest.model import RestApiDefaults

if TYPE_CHECKING:
    from prometheus_client import CollectorRegistry

    from loom.prometheus import PrometheusExecutionObserver

__all__ = ["FastAPIRuntime"]

_logger = logging.getLogger(__name__)


_AGENTS_SECTION = "agents"
_AGENTS_CONTRIBUTOR = "loom.ai.describe:describe_agents"


_REST_SECTION = "app.rest"


class RestConfig(_discovery.RawRestRouteConfig, kw_only=True, forbid_unknown_fields=True):
    """The ``app.rest`` section of one HTTP application.

    ``docs_public`` and ``health_public`` say whether the documentation and
    ``GET /health`` answer callers without credentials in an application
    that authenticates; both do by default. ``custom_routes`` lists the
    paths of the routes the application adds beside loom's, which loom does
    not lock: a deployed application that authenticates refuses to start with
    one that is missing. ``login`` signs people in from a browser; without it no
    login route is mounted.
    """

    title: str = "Loom API"
    version: str = "0.1.0"
    docs_url: str | None = "/docs"
    redoc_url: str | None = "/redoc"
    openapi_url: str | None = "/openapi.json"
    docs_public: bool = True
    health_public: bool = True
    max_body_bytes: int = DEFAULT_MAX_BODY_BYTES
    auth: RestAuthConfig = msgspec.field(default_factory=RestAuthConfig)
    cors: CorsConfig | None = None
    login: LoginConfig | None = None
    middleware: tuple[str, ...] = ()
    custom_routes: tuple[str, ...] = ()
    defaults: RestApiDefaults = msgspec.field(default_factory=RestApiDefaults)

    def __post_init__(self) -> None:
        """Refuse a login whose session a pattern of origins could use."""
        if self.login is not None:
            Origins(self.login.origin, self.cors)

    @classmethod
    def from_context(cls, ctx: ConfigContext) -> RestConfig:
        """Decode ``app.rest`` or use its defaults when the section is absent.

        Raises:
            ConfigError: If the section does not decode.
        """
        return ctx.section_or_default(_REST_SECTION, cls, cls())

    @property
    def documentation_paths(self) -> tuple[str, ...]:
        """The schema and documentation pages FastAPI serves; a ``null`` URL serves none.

        FastAPI mounts the docs and redoc pages only beside a schema, so
        without ``openapi_url`` nothing is served.
        """
        if not self.openapi_url:
            return ()
        return tuple(path for path in (self.openapi_url, self.docs_url, self.redoc_url) if path)

    def lock_documentation(self, app: FastAPI, auth: ResolvedAuth) -> None:
        """Make the documentation routes of *app* refuse anonymous callers unless ``docs_public``.

        Only the routes FastAPI mounted are locked. The Swagger UI OAuth2
        redirect page is part of them when the docs page is served.
        """
        served_docs = bool(self.openapi_url and self.docs_url)
        redirect = app.swagger_ui_oauth2_redirect_url if served_docs else None
        paths = (*self.documentation_paths, *((redirect,) if redirect else ()))
        auth.lock_paths(app, paths, is_public=self.docs_public)

    def mount_cors(self, app: Starlette) -> None:
        """Mount CORS on the application when configured."""
        if self.cors is not None:
            app.add_middleware(CORSMiddleware, **self.cors.middleware_options())


class PrometheusMetrics:
    """Build and mount the Prometheus metrics that share a registry and scrape path."""

    def __init__(
        self, config: PrometheusObservabilityConfig, registry: CollectorRegistry | None
    ) -> None:
        self._config = config
        self._registry = registry

    @property
    def is_enabled(self) -> bool:
        """Whether the application exports Prometheus metrics."""
        return self._config.enabled

    @property
    def scrape_path(self) -> str:
        """Return the configured scrape path."""
        config = self._config.config
        return config.path if config is not None else "/metrics"

    def execution_observer(self) -> PrometheusExecutionObserver | None:
        """Build the lifecycle observer when metrics are enabled."""
        if not self.is_enabled:
            return None
        return prometheus_island().PrometheusExecutionObserver(registry=self._registry)

    def pool_metrics(self, application: str) -> PoolMetricsSink | None:
        """Build the pool metrics sink when metrics are enabled."""
        if not self.is_enabled:
            return None
        return prometheus_island().PrometheusPoolMetrics(
            self._registry, application=application, entrypoint=SERVER_PROFILE.name
        )

    def mount(self, app: FastAPI, auth: ResolvedAuth) -> None:
        """Mount the middleware and scrape endpoint when metrics are enabled.

        The scrape path answers callers without credentials unless
        ``observability.prometheus.public`` is ``false``.

        Raises:
            InvalidValue: When the scrape path declares a path parameter.
            MissingExtraError: When metrics are enabled and the Prometheus extra is unavailable.
        """
        if not self.is_enabled:
            return
        path = self.scrape_path
        if "{" in path:
            raise InvalidValue("metrics.path must not contain path parameters")
        prometheus = prometheus_island()
        app.add_middleware(prometheus.PrometheusMiddleware, registry=self._registry)

        def _scrape() -> Response:
            content, media_type = prometheus.scrape_response(self._registry)
            return Response(content=content, media_type=media_type)

        def _scrape_trailing_slash() -> Response:
            return Response(status_code=404)

        app.add_api_route(path, _scrape, methods=["GET"], include_in_schema=False)
        app.add_api_route(
            f"{path}/", _scrape_trailing_slash, methods=["GET"], include_in_schema=False
        )
        auth.lock_paths(app, (path, f"{path}/"), is_public=self._config.public)


_MiddlewareClass = Any


@dataclasses.dataclass(frozen=True)
class CompiledApi:
    """The compiled routes of an application, and what runs their use cases.

    Args:
        routes: Fully resolved routes, in mounting order.
        factory: Builds the use case of each request.
        executor: Drives the use-case pipeline.
        defaults: Policy used to resolve the compiled routes.
        authenticates: Whether the application verifies its callers; a route
            not declared ``public`` then refuses an anonymous one.
    """

    routes: tuple[CompiledRoute, ...]
    factory: UseCaseFactory
    executor: UseCaseExecutor
    defaults: RestApiDefaults
    authenticates: bool

    @classmethod
    def from_kernel(
        cls,
        kernel: Kernel,
        routes: RouteSelection,
        *,
        authenticates: bool,
        defaults: RestApiDefaults | None = None,
    ) -> CompiledApi:
        """Compile *routes* against *kernel*, as every HTTP transport serves them.

        Args:
            kernel: The kernel compiling the use cases of *routes*.
            routes: The selected routes.
            authenticates: Whether the application verifies its callers.
            defaults: Policy resolving the routes; :class:`RestApiDefaults`
                when ``None``.

        Raises:
            TypeError: If *routes* is not a ``RouteSelection``.
            InterfaceCompilationError: If a served route fails a check that needs
                its plan, or a route declares ``pagination: cursor`` while no cursor key is
                configured under ``stores.settings.cursors``.
        """
        if not isinstance(routes, RouteSelection):
            raise InvalidType(
                "REST routes must be a RouteSelection instance, "
                f"got {type(routes).__name__}. Pass "
                "RouteSources.from_interfaces(python=[...]).select_routes()."
            )
        policy = defaults if defaults is not None else RestApiDefaults()
        compiled = RestInterfaceCompiler(kernel.compiler, defaults=policy).compile_selection(routes)
        codec = kernel.container.resolve_or_none(CursorCodec) or CursorCodec.disabled()
        if not codec.is_enabled:
            for route in compiled:
                if route.effective_pagination_mode is PaginationMode.CURSOR:
                    raise InterfaceCompilationError(
                        f"{route.interface_name}: route ({route.route.method.upper()}, "
                        f"{route.route.path!r}) declares pagination: cursor, but no cursor key is "
                        f"configured: set keys under {CURSORS_SECTION}"
                    )
        return cls(
            routes=tuple(compiled),
            factory=kernel.factory,
            executor=kernel.executor,
            defaults=policy,
            authenticates=authenticates,
        )

    def mount_fastapi(
        self,
        *,
        observability: Observability | None = None,
        middleware: Sequence[_MiddlewareClass] = (),
        documented: bool = True,
        **fastapi_kwargs: Any,
    ) -> FastAPI:
        """Serve the compiled routes on a new FastAPI application.

        Args:
            observability: Runtime that opens one span per request.
            middleware: ASGI middleware classes, the first one outermost.
            documented: Whether the routes get OpenAPI schemas and the
                application may serve them; ``False`` overrides the three
                documentation URLs with ``None``.
            **fastapi_kwargs: Passed to ``FastAPI``.
        """
        runtime = observability or Observability.noop()
        if not documented:
            fastapi_kwargs |= {"openapi_url": None, "docs_url": None, "redoc_url": None}
        app = FastAPI(**fastapi_kwargs)
        register_error_handlers(app)

        for mw_class in reversed(middleware):
            app.add_middleware(mw_class)

        components: dict[str, Any] = {}
        for route in self.routes:
            documentation = RouteOpenAPI(route, components).documentation() if documented else {}
            self._mount_route(app, route, runtime, documentation)
        if components:
            self._register_openapi_components(app, components)

        return app

    def _mount_route(
        self,
        app: FastAPI,
        compiled_route: CompiledRoute,
        observability: Observability,
        documentation: dict[str, Any],
    ) -> None:
        binding = RouteBinding.from_compiled_route(compiled_route, authenticates=self.authenticates)
        handler = RouteHandler(binding, self.factory, self.executor, observability)
        app.add_api_route(
            path=compiled_route.full_path,
            endpoint=handler.endpoint(),
            methods=[compiled_route.route.method.upper()],
            status_code=compiled_route.route.status_code,
            tags=list(compiled_route.interface_tags),
            **documentation,
        )
        binding.lock(cast(Route, app.router.routes[-1]))

    @staticmethod
    def _register_openapi_components(app: FastAPI, schemas: dict[str, Any]) -> None:
        """Patch ``app.openapi`` to inject ``schemas`` into ``components.schemas``.

        Args:
            app: FastAPI application whose OpenAPI generator to patch.
            schemas: Mapping of component name → JSON Schema fragment collected
                during route binding (nested ``$defs`` from msgspec/pydantic).
        """
        original_openapi = app.openapi

        def _openapi() -> dict[str, Any]:
            doc = original_openapi()
            doc.setdefault("components", {}).setdefault("schemas", {}).update(schemas)
            return doc

        app.openapi = _openapi  # type: ignore[method-assign]


@dataclasses.dataclass
class RestDeclaration:
    """The routes and request stack of one HTTP application, resolved after seal."""

    name: str
    rest: RestConfig
    auth_config: RestAuthConfig
    checks: CheckRun
    metrics: PrometheusMetrics
    routes: RouteSelection
    sql_config: SqlConfig | None
    middleware: tuple[type[RequestMiddleware], ...] = ()
    auth_section: str | None = dataclasses.field(default=None, kw_only=True)
    serves_login: bool = dataclasses.field(default=True, kw_only=True)
    _resolved: tuple[ResolvedAuth, SqlExposure | None] | None = dataclasses.field(
        default=None, init=False, repr=False
    )

    def resolve_auth(self, container: LoomContainer) -> None:
        """Resolve authentication and validate any SQL exposure after seal."""
        auth = ResolvedAuth.from_config(self.auth_config, container, auth_section=self.auth_section)
        auth.require_deployed_claims(self.checks)
        sql = None if self.sql_config is None else SqlExposure(self.sql_config, auth)
        self._resolved = (auth, sql)

    @property
    def _resolved_auth_and_sql(self) -> tuple[ResolvedAuth, SqlExposure | None]:
        if self._resolved is None:
            raise CompositionStateError(
                CompositionErrorCode.RESOLVED_AFTER_SEAL.issue(component="RestDeclaration")
            )
        return self._resolved

    @property
    def auth(self) -> ResolvedAuth:
        """The authentication mechanism resolved during composition."""
        return self._resolved_auth_and_sql[0]

    @property
    def sql(self) -> SqlExposure | None:
        """The SQL exposure validated during composition, if declared."""
        return self._resolved_auth_and_sql[1]

    def compile(self, kernel: Kernel) -> CompiledApi:
        """Compile the served routes with this application's defaults and authentication."""
        return CompiledApi.from_kernel(
            kernel,
            self.routes,
            authenticates=self.auth.authenticates,
            defaults=self.rest.defaults,
        )

    def build_introspection(self, ai: AiWiring) -> AppIntrospection:
        """Build the self-description of the application under construction.

        The AI contribution is a *string* reference resolved only when the
        description is asked for, so an application without an ``ai:`` section
        never imports the pillar.
        """
        contributors: tuple[ContributorRef, ...] = ()
        if ai.config is not None:
            contributors = (
                ContributorRef(
                    section=_AGENTS_SECTION,
                    contributor=_AGENTS_CONTRIBUTOR,
                    subject=ai.plans,
                ),
            )
        return AppIntrospection(
            name=self.name,
            version=self.rest.version,
            contributors=contributors,
        )

    def mount_agents(self, app: FastAPI, ai: AiWiring, observability: Observability) -> None:
        """Mount the HTTP surface of every opted-in agent and the A2A surface of every exposed one.

        The agent surfaces are imported only when the application hosts agents,
        and the A2A one only when the ``ai.a2a`` section is present.

        Raises:
            ConfigError: When a private agent is served while the application
                verifies no caller, or verifies JWTs without a validated ``aud``.
        """
        config, host = ai.config, ai.agent_host
        if config is None or host is None:
            return
        from loom.http.fastapi._agents.endpoints import AgentExposure

        AgentExposure(host, config, self.auth, observability).mount_on(app)
        if config.a2a is None:
            return
        from loom.http.fastapi._a2a.server import A2AExposure

        A2AExposure(host, config, ai.plans, self.auth, observability).mount_on(app)

    def mount_login(self, app: FastAPI) -> None:
        """Mount the login routes when ``app.rest.login`` is set and this application serves them.

        Raises:
            MissingExtraError: When the ``login`` extra is not installed.
            InterfaceCompilationError: When an interface declares one of the routes.
        """
        if self.rest.login is None or not self.serves_login:
            return
        island = import_optional("loom.http.fastapi._login", extra="login")
        island.LoginInterface.from_config(self.rest.login, self.rest.cors).mount_on(app)

    def mount_request_stack(
        self,
        app: Starlette,
        container: LoomContainer,
        *,
        scrape_app: FastAPI | None = None,
    ) -> None:
        """Mount the request middlewares every HTTP transport serves, in their one order.

        Each call wraps the previous one: from the outside in, CORS, metrics,
        request tracing, the body cap, authentication, and configured
        middleware in declaration order. The body cap sits
        outside authentication, so an oversized body is refused before any token
        is verified; tracing wraps the cap, so its ``413`` and every ``401`` carry
        a trace id; CORS goes outermost, so a preflight ``OPTIONS`` is answered
        without reaching a route.

        Args:
            app: Application to mutate.
            container: Sealed container holding the installed providers.
            scrape_app: The FastAPI application serving the Prometheus endpoint.
        """
        for provider in reversed(self.middleware):
            app.add_middleware(container.resolve(provider).built_around)
        self.auth.mount(app)
        app.add_middleware(BodySizeLimitMiddleware, max_bytes=self.rest.max_body_bytes)
        app.add_middleware(TraceIdMiddleware)
        if scrape_app is not None:
            self.metrics.mount(scrape_app, self.auth)
        self.rest.mount_cors(app)

    @classmethod
    def compose(
        cls,
        project: Project,
        *,
        metrics_registry: CollectorRegistry | None = None,
        auth_section: str | None = None,
        select_interfaces: _discovery.InterfaceSelector | None = None,
        serves_login: bool = True,
    ) -> tuple[Recipe, RestDeclaration]:
        """Validate ``app.rest``, read every declared route and select the served ones.

        The kernel holds the use cases of every declared route, whatever this
        composition serves. The one composition of every HTTP runtime, so the configuration, the
        authentication and route discovery have one source of truth.

        Args:
            project: What the entry point composes from.
            metrics_registry: Prometheus registry of the metrics; the global one
                when ``None``.
            auth_section: Dot-path of a section with the ``app.rest.auth``
                schema that replaces it.
            select_interfaces: Narrows the served interfaces; every one when ``None``.
            serves_login: Whether this application mounts the login ``app.rest.login`` sets.

        Raises:
            ConfigError: When the REST, authentication or SQL configuration cannot be decoded.
            RestInterfaceConfigError: When a YAML interface or disabled route
                is malformed.
            InvalidUse: When discovery finds nothing to serve or a generated
                interface's model is undiscovered.
        """
        ctx = project.config
        rest_cfg = RestConfig.from_context(ctx)
        middleware: tuple[type[RequestMiddleware], ...] = ()
        if rest_cfg.middleware:
            middleware = RequestMiddleware.named(
                enumerate(rest_cfg.middleware), project.discovered.installers
            )
        metrics = PrometheusMetrics(project.observability_config.prometheus, metrics_registry)
        auth_cfg = (
            rest_cfg.auth if auth_section is None else ctx.section(auth_section, RestAuthConfig)
        )
        sql_config = project.sql_config
        routes = _discovery.RestRoutes(project)
        declared = cls(
            name=project.app.name,
            rest=rest_cfg,
            auth_config=auth_cfg,
            auth_section=auth_section,
            serves_login=serves_login,
            checks=project.check_run,
            metrics=metrics,
            routes=routes.select_routes(select_interfaces),
            sql_config=sql_config,
            middleware=middleware,
        )
        recipe = Recipe(
            profile=SERVER_PROFILE,
            discovered=routes.components,
            default_store_plugin=SQLALCHEMY_BACKEND,
            check_scope=CheckScope(
                required=frozenset({ConfigSection.APP_REST}), prepared={CHECKS: (declared.routes,)}
            ),
            agents=True,
            log_runtime=LogRuntime.FASTAPI,
            execution_observer=metrics.execution_observer(),
            pool_metrics=metrics.pool_metrics(project.app.name),
            after_seal=declared.resolve_auth,
        )
        return recipe, declared


class FastAPIRuntime:
    """Serve a composed application over HTTP with FastAPI.

    One instance composes one application: :meth:`recipe` keeps the
    routes it selects and resolves authentication after seal for :meth:`mount`.

    Args:
        metrics_registry: Prometheus registry for the middleware and the
            scrape endpoint; the global one when ``None``.
    """

    def __init__(
        self,
        *,
        metrics_registry: CollectorRegistry | None = None,
    ) -> None:
        self._metrics_registry = metrics_registry
        self._declared: RestDeclaration | None = None
        self._is_mounted = False

    def recipe(self, project: Project) -> Recipe:
        """Validate ``app.rest`` and discover the served routes and their use cases.

        Raises:
            ConfigError: When the REST, authentication or SQL configuration cannot be decoded,
                or ``app.rest.auth`` selects ``api_gateway``, which only Lambda serves.
            RestInterfaceConfigError: When a YAML interface or disabled route
                is malformed.
            InvalidUse: When discovery finds nothing to serve or a generated
                interface's model is undiscovered.
            CompositionStateError: When this instance already composed an
                application.
        """
        if self._declared is not None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_ALREADY_COMPOSED.issue(component="FastAPIRuntime")
            )
        recipe, self._declared = RestDeclaration.compose(
            project,
            metrics_registry=self._metrics_registry,
        )
        if self._declared.auth_config.api_gateway is not None:
            raise ConfigError(
                f"'{ConfigSection.APP_REST_AUTH}.api_gateway' reads the claims API Gateway passes "
                "to a Lambda, and this process receives none: select 'jwt' in this environment."
            )
        return recipe

    def mount(self, application: Application) -> FastAPI:
        """Mount routes, authentication, health, SQL and agent endpoints on *application*.

        Each surface reads its own ``public`` setting as it is mounted:
        documentation, metrics, health, and each agent's ``allow_anonymous``.

        Raises:
            CompositionStateError: When :meth:`recipe` has not run on this
                instance, or when this instance already mounted its application.
        """
        if self._declared is None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_RECIPE_MISSING.issue(component="FastAPIRuntime")
            )
        if self._is_mounted:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_ALREADY_MOUNTED.issue(component="FastAPIRuntime")
            )
        self._is_mounted = True
        declared = self._declared
        rest_cfg, auth = declared.rest, declared.auth

        @asynccontextmanager
        async def lifespan(served: FastAPI) -> AsyncGenerator[None]:
            if auth.authenticates and declared.checks.enforces(CUSTOM_ROUTE_CHECK):
                custom_routes.require_declared(served)
            async with application.running():
                yield

        app = declared.compile(application.kernel).mount_fastapi(
            observability=application.observability,
            title=rest_cfg.title,
            version=rest_cfg.version,
            docs_url=rest_cfg.docs_url,
            redoc_url=rest_cfg.redoc_url,
            openapi_url=rest_cfg.openapi_url,
            lifespan=lifespan,
        )
        rest_cfg.lock_documentation(app, auth)
        declared.mount_request_stack(app, application.kernel.container, scrape_app=app)
        health = HealthEndpoint(application.readiness_probes())
        health.mount_on(app)
        auth.lock_paths(app, (HEALTH_PATH,), is_public=rest_cfg.health_public)
        if declared.sql is not None:
            declared.sql.mount_on(app, application.sql.service, application.observability)
        declared.mount_agents(app, application.ai, application.observability)
        declared.mount_login(app)
        setattr(
            app.state,
            INTROSPECTION_STATE_ATTR,
            declared.build_introspection(application.ai),
        )
        health.reject_collision(app)
        custom_routes = CustomRoutes.after_mount(app, rest_cfg.custom_routes)
        return app
