"""The FastAPI runtime: how an HTTP entry point composes and serves an application."""

from __future__ import annotations

import dataclasses
import logging
import warnings
from collections.abc import AsyncGenerator, Callable, Collection, Mapping
from contextlib import asynccontextmanager
from inspect import signature
from typing import Any, cast

import msgspec
import prometheus_client
from fastapi import FastAPI
from prometheus_client import CollectorRegistry
from starlette.applications import Starlette
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import Response
from starlette.types import ASGIApp

from loom.composition import (
    AiWiring,
    Application,
    CompositionErrorCode,
    CompositionStateError,
    Project,
    Recipe,
)
from loom.core.bootstrap.kernel import Kernel
from loom.core.checks import CheckScope
from loom.core.config import (
    ConfigContext,
    ConfigError,
    ConfigSection,
)
from loom.core.config.loader import convert_section
from loom.core.discovery.base import AppComponents
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.introspection import (
    INTROSPECTION_STATE_ATTR,
    AppIntrospection,
    ContributorRef,
)
from loom.core.logger import LogRuntime
from loom.core.model.introspection import ModelDeclaration
from loom.core.observability.config import PrometheusObservabilityConfig
from loom.core.stores import (
    SERVER_PROFILE,
    PoolMetricsSink,
)
from loom.core.stores.catalog import SQLALCHEMY_BACKEND, store_of
from loom.core.stores.repository.registry import RepositoryRegistration
from loom.core.symbols import import_symbol
from loom.http.asgi import DEFAULT_MAX_BODY_BYTES, BodySizeLimitMiddleware
from loom.prometheus import PrometheusExecutionObserver
from loom.prometheus.db_pool import PrometheusPoolMetrics
from loom.prometheus.middleware import PrometheusMiddleware
from loom.rest.auth import (
    Authenticator,
    JwtAuthConfig,
)
from loom.rest.auth.config import DEFAULT_EXCLUDE_PATHS
from loom.rest.autocrud import CRUD_OP_CAPABILITY, GeneratedCrud
from loom.rest.compiler import RouteSources
from loom.rest.config import (
    DisableRouteConfig,
    RestInterfaceConfig,
    validate_disable_routes_config,
    validate_interfaces_config,
)
from loom.rest.cors import CorsConfig
from loom.rest.discovery import interfaces_in, route_use_cases
from loom.rest.fastapi._auto_ai import _bind_agent_surfaces
from loom.rest.fastapi._auto_auth import (
    _AuthWiring,
    _mount_authentication,
    _require_deployed_jwt_claims,
    _resolve_authentication,
)
from loom.rest.fastapi._auto_sql import _check_sql_section, _warn_sql_endpoints
from loom.rest.fastapi._exclusions import verify_exclusion_paths
from loom.rest.fastapi.app import CompiledApi
from loom.rest.fastapi.health import HEALTH_PATH, mount_health, reject_health_collision
from loom.rest.fastapi.sql import (
    mount_sql_endpoints,
)
from loom.rest.middleware import TraceIdMiddleware
from loom.rest.model import RestApiDefaults, RestInterface

_logger = logging.getLogger(__name__)


_AGENTS_SECTION = "agents"
_AGENTS_CONTRIBUTOR = "loom.ai.describe:describe_agents"


class _RestAuthConfig(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    jwt: JwtAuthConfig | None = None
    custom: bool = False
    exclude_paths: tuple[str, ...] = DEFAULT_EXCLUDE_PATHS


_REST_SECTION = "app.rest"
_INTERFACES_KEY = "app.rest.interfaces"
_DISABLE_ROUTES_KEY = "app.rest.disable_routes"


class _RestConfig(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    backend: str = "fastapi"
    title: str = "Loom API"
    version: str = "0.1.0"
    docs_url: str | None = "/docs"
    redoc_url: str | None = "/redoc"
    openapi_url: str | None = "/openapi.json"
    max_body_bytes: int = DEFAULT_MAX_BODY_BYTES
    auth: _RestAuthConfig = msgspec.field(default_factory=_RestAuthConfig)
    cors: CorsConfig | None = None
    middleware: tuple[str, ...] = ()
    defaults: RestApiDefaults = msgspec.field(default_factory=RestApiDefaults)
    interfaces: dict[str, Any] = msgspec.field(default_factory=dict)
    disable_routes: tuple[Any, ...] = ()

    @classmethod
    def from_context(cls, ctx: ConfigContext) -> _RestConfig:
        """Decode ``app.rest`` or use its defaults when the section is absent.

        ``interfaces`` and ``disable_routes`` come out untouched: :class:`RestRoutes`
        validates and decodes them, naming the entry at fault.

        Raises:
            ConfigError: If the section does not decode.
        """
        return ctx.section_or_default(_REST_SECTION, cls, cls())

    def resolve_middleware(self) -> tuple[Callable[[ASGIApp], ASGIApp], ...]:
        """Resolve the configured ASGI classes in order without constructing them.

        Raises:
            ConfigError: If a reference does not resolve to a class that
                accepts the wrapped ASGI application as its sole argument.
        """
        classes: list[Callable[[ASGIApp], ASGIApp]] = []
        app_sentinel = object()
        for index, reference in enumerate(self.middleware):
            entry = f"{_REST_SECTION}.middleware[{index}] {reference!r}"
            try:
                middleware = import_symbol(reference)
            except (InvalidValue, ImportError, AttributeError) as exc:
                raise ConfigError(f"{entry}: {exc}") from exc
            if not isinstance(middleware, type):
                raise ConfigError(f"{entry}: expected an ASGI middleware class")
            try:
                signature(middleware).bind(app_sentinel)
            except (TypeError, ValueError) as exc:
                raise ConfigError(
                    f"{entry}: constructor must accept one positional ASGI app: {exc}"
                ) from exc
            classes.append(cast(Callable[[ASGIApp], ASGIApp], middleware))
        return tuple(classes)

    def documentation_paths(self, metrics: _RestMetrics) -> tuple[str, ...]:
        """Return the effective docs, schema, metrics and health paths of the application."""
        candidates = [self.docs_url, self.redoc_url, self.openapi_url]
        if metrics.is_enabled:
            candidates.append(metrics.path)
        candidates.append(HEALTH_PATH)
        return tuple(dict.fromkeys(path for path in candidates if path))

    def mount_cors(self, app: Starlette) -> None:
        """Mount CORS on the application when configured."""
        if self.cors is not None:
            app.add_middleware(CORSMiddleware, **self.cors.middleware_options())


InterfaceSelector = Callable[
    [Mapping[str, tuple[type[RestInterface[Any]], ...]]], Collection[type[RestInterface[Any]]]
]
"""Picks the interfaces to serve from every interface by name: a Python one by
its class name, a YAML one by its ``app.rest.interfaces`` key."""


class RestRoutes:
    """Discover, select and validate the routes served from a project.

    Route discovery reads no authentication secrets. The resulting components
    describe what the kernel composes, and sources describe what the transport mounts.
    """

    def __init__(
        self, project: Project, select_interfaces: InterfaceSelector | None = None
    ) -> None:
        self._project = project
        interfaces, disabled = self._route_config()
        self._configured = {name: cfg.build_interface(name) for name, cfg in interfaces.items()}
        discovered = project.discovered
        self._python = interfaces_in(discovered)
        if not discovered.use_cases and not self._python and not discovered.agent_specs:
            raise InvalidUse(
                "Nothing discovered: no UseCase, no RestInterface and no agents. "
                "Set app.packages or app.agents."
            )
        discovered = discovered.with_changes(
            use_cases=discovered.use_cases + self._unknown_route_use_cases(discovered, self._python)
        )

        python_interfaces = self._python
        config_interfaces = tuple(self._configured.values())
        unserved: tuple[type[RestInterface[Any]], ...] = ()
        if select_interfaces is not None:
            selection = frozenset(select_interfaces(self._interfaces_by_name()))
            unserved = tuple(i for i in python_interfaces if i not in selection)
            python_interfaces = tuple(i for i in python_interfaces if i in selection)
            config_interfaces = tuple(i for i in config_interfaces if i in selection)
        served = python_interfaces + config_interfaces
        components = self._fold_config_interfaces(discovered, config_interfaces)
        self._reject_autocrud_without_model(components, served)
        self.components = self._gate_autocrud_capabilities(components, served)
        self.sources = RouteSources(
            python=python_interfaces,
            config=config_interfaces,
            disabled=tuple((d.method, d.path) for d in disabled),
            unserved=unserved,
        )

    def _route_config(
        self,
    ) -> tuple[dict[str, RestInterfaceConfig], tuple[DisableRouteConfig, ...]]:
        """Validate route declarations and decode them without resolving REST auth."""
        ctx = self._project.config
        raw_interfaces = convert_section(
            ctx.raw(_INTERFACES_KEY, {}), _INTERFACES_KEY, dict[str, Any]
        )
        validate_interfaces_config(raw_interfaces)
        raw_disable_routes = convert_section(
            ctx.raw(_DISABLE_ROUTES_KEY, ()), _DISABLE_ROUTES_KEY, tuple[Any, ...]
        )
        validate_disable_routes_config(raw_disable_routes)
        return (
            convert_section(raw_interfaces, _INTERFACES_KEY, dict[str, RestInterfaceConfig]),
            convert_section(
                raw_disable_routes, _DISABLE_ROUTES_KEY, tuple[DisableRouteConfig, ...]
            ),
        )

    def _fold_config_interfaces(
        self, components: AppComponents, config_interfaces: tuple[type[RestInterface[Any]], ...]
    ) -> AppComponents:
        """Extend discovery with interfaces declared in ``app.rest.interfaces``.

        Folded in right after discovery so every later step — CRUD gating, model
        registration, use-case compilation — treats a config interface exactly
        like a Python one.  Additive only: a use case or model discovery already
        found is never duplicated, so a use case reached by both a Python route
        and the package scan still compiles once.

        """
        if not config_interfaces:
            return components
        new_use_cases = self._unknown_route_use_cases(components, config_interfaces)
        models = list(components.models)
        known_models = set(models)
        for use_case in new_use_cases:
            model = use_case.main_repo_model()
            if model is None:
                continue
            persistible = ModelDeclaration(model).persistible_model
            if persistible is not None and persistible not in known_models:
                models.append(persistible)
                known_models.add(persistible)
        return components.with_changes(
            models=tuple(models),
            use_cases=components.use_cases + new_use_cases,
        )

    @staticmethod
    def _unknown_route_use_cases(
        components: AppComponents, interfaces: tuple[type[RestInterface[Any]], ...]
    ) -> tuple[type[Any], ...]:
        """Return the routes' use cases missing from the discovered components."""
        known = set(components.use_cases)
        return tuple(use_case for use_case in route_use_cases(interfaces) if use_case not in known)

    def _interfaces_by_name(self) -> dict[str, tuple[type[RestInterface[Any]], ...]]:
        named: dict[str, list[type[RestInterface[Any]]]] = {}
        for interface in self._python:
            named.setdefault(interface.__name__, []).append(interface)
        for key, interface in self._configured.items():
            named.setdefault(key, []).append(interface)
        return {name: tuple(found) for name, found in named.items()}

    @staticmethod
    def _reject_autocrud_without_model(
        components: AppComponents, served: tuple[type[RestInterface[Any]], ...]
    ) -> None:
        """Reject generated CRUD routes over a model discovery never found.

        Auto-CRUD derives its operations from the model's repository, so an
        interface whose generated routes name an undiscovered model would mount
        routes that fail on their first request — whatever backend serves them, and
        including ``none``, which registers no repository at all. An interface that
        declared its own routes generates none and is left alone.

        Raises:
            RuntimeError: When such an interface exists, naming both classes.
        """
        known = set(components.models)
        for interface in served:
            model = interface.auto_crud_model
            if model is not None and model not in known:
                raise InvalidUse(
                    f"{interface.__name__} generates CRUD routes over "
                    f"{model.__name__}, which discovery did not find. Add its package to "
                    "app.packages so its "
                    "repository is registered."
                )

    def _gate_autocrud_capabilities(
        self, components: AppComponents, served: tuple[type[RestInterface[Any]], ...]
    ) -> AppComponents:
        """Mount only the CRUD operations the serving repository class declares.

        The repository is the explicit ``repository_for`` class when there is one,
        else the ``repository_type`` of the backend of the model's store. An
        empty ``include`` is recomputed from scratch and narrowed to the declared
        capabilities, so a later boot on another backend in the same process
        sees its own routes; an explicit ``include`` is honoured verbatim or
        refused.

        Use cases of pruned routes are removed from the application components
        so the kernel neither compiles nor registers them.

        Raises:
            RuntimeError: When the backend serves no repositories, when an
                explicit ``include`` names an operation the repository lacks, or
                when narrowing leaves no route; each names model and backend.
        """
        pruned: set[type[Any]] = set()
        for interface in served:
            if interface.auto_crud_model is not None:
                pruned.update(self._gate_interface(interface, interface.auto_crud_model))
        mounted = {route.use_case for interface in served for route in interface.routes}
        dropped = pruned - mounted
        return components.with_changes(
            use_cases=tuple(uc for uc in components.use_cases if uc not in dropped),
        )

    def _gate_interface(
        self, interface: type[RestInterface[Any]], model: type[Any]
    ) -> frozenset[type[Any]]:
        """Narrow one interface's generated routes; return the use cases pruned from it."""
        key = store_of(model)
        backend = self._project.resolve_store_plugin(key, default=SQLALCHEMY_BACKEND)
        backend_name = backend.name
        repository_type = RepositoryRegistration.repository_type_for(model, backend.repository_type)
        if repository_type is None:
            raise InvalidUse(
                f"{interface.__name__} generates CRUD routes over {model.__name__}, but "
                f"stores.{key}.backend {backend_name!r} serves no repositories."
            )
        supported = GeneratedCrud.supported_crud_ops(repository_type)
        if interface.include:
            missing = [
                op for op in interface.include if op in CRUD_OP_CAPABILITY and op not in supported
            ]
            if missing:
                raise InvalidUse(
                    f"{interface.__name__} includes {missing[0]!r} over {model.__name__}, which "
                    f"backend {backend_name!r} does not support (missing: {missing})."
                )
            return frozenset()
        generated = GeneratedCrud(model).routes(())
        interface.routes = tuple(
            r for r in generated if GeneratedCrud.crud_op_of(r.use_case) in supported
        )
        if not interface.routes:
            raise InvalidUse(
                f"{interface.__name__} generates CRUD routes over {model.__name__}, but "
                f"backend {backend_name!r} ({repository_type.__name__}) supports none of "
                f"{sorted(op.value for op in CRUD_OP_CAPABILITY)}."
            )
        kept = {route.use_case for route in interface.routes}
        return frozenset(route.use_case for route in generated if route.use_case not in kept)


class _RestMetrics:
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
    def path(self) -> str:
        """Return the configured scrape path."""
        config = self._config.config
        return config.path if config is not None else "/metrics"

    def build_execution_observer(self) -> PrometheusExecutionObserver | None:
        """Build the lifecycle observer when metrics are enabled."""
        if not self.is_enabled:
            return None
        return PrometheusExecutionObserver(registry=self._registry)

    def build_pool_metrics(self, application: str) -> PoolMetricsSink | None:
        """Build the pool metrics sink when metrics are enabled."""
        if not self.is_enabled:
            return None
        return PrometheusPoolMetrics(
            self._registry, application=application, entrypoint=SERVER_PROFILE.name
        )

    def mount(self, app: FastAPI) -> None:
        """Mount the middleware and scrape endpoint when metrics are enabled."""
        if not self.is_enabled:
            return
        path = self.path
        if "{" in path:
            raise InvalidValue("metrics.path must not contain path parameters")
        app.add_middleware(PrometheusMiddleware, registry=self._registry)
        scrape_registry = self._registry or prometheus_client.REGISTRY

        def _scrape() -> Response:
            return Response(
                content=prometheus_client.generate_latest(scrape_registry),
                media_type=prometheus_client.CONTENT_TYPE_LATEST,
            )

        def _scrape_trailing_slash() -> Response:
            return Response(status_code=404)

        app.add_api_route(path, _scrape, methods=["GET"], include_in_schema=False)
        app.add_api_route(
            f"{path}/", _scrape_trailing_slash, methods=["GET"], include_in_schema=False
        )


@dataclasses.dataclass(frozen=True)
class RestDeclaration:
    """The routes, authentication and request stack resolved for one HTTP application."""

    name: str
    rest: _RestConfig
    auth: _AuthWiring
    metrics: _RestMetrics
    routes: RouteSources
    middleware: tuple[Callable[[ASGIApp], ASGIApp], ...] = ()

    def compile(self, kernel: Kernel) -> CompiledApi:
        """Compile the served routes with this application's defaults."""
        return CompiledApi.from_kernel(kernel, self.routes, defaults=self.rest.defaults)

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

    def mount_request_stack(
        self,
        app: Starlette,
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
        without reaching authentication, which would refuse it for carrying no
        credentials.

        Args:
            app: Application to mutate.
            scrape_app: The FastAPI application serving the Prometheus endpoint.
        """
        for middleware in reversed(self.middleware):
            app.add_middleware(middleware)
        _mount_authentication(app, self.auth)
        app.add_middleware(BodySizeLimitMiddleware, max_bytes=self.rest.max_body_bytes)
        app.add_middleware(TraceIdMiddleware)
        if scrape_app is not None:
            self.metrics.mount(scrape_app)
        self.rest.mount_cors(app)

    def warn_anonymous_schema(self) -> None:
        """Warn when an authenticated application publishes its schema anonymously.

        The OpenAPI document lists every route, parameter and field: it is the map
        of the attack surface. An application that bothers to authenticate and then
        serves that map without credentials is almost always an oversight.
        """
        if self.auth.authenticator is None:
            return
        anonymous = [
            path
            for path in (self.rest.openapi_url, self.rest.docs_url, self.rest.redoc_url)
            if path and path in self.auth.exclude_paths
        ]
        if not anonymous:
            return
        warnings.warn(
            f"Authentication is enabled but {', '.join(anonymous)} "
            f"{'are' if len(anonymous) > 1 else 'is'} served without it: the API schema "
            "describes every route, parameter and field of this service. Set "
            "'app.rest.openapi_url: null' (and the docs urls) in production, or remove "
            "them from the authentication 'exclude_paths'.",
            stacklevel=3,
        )

    @classmethod
    def compose(
        cls,
        project: Project,
        *,
        authenticator: Authenticator | None = None,
        metrics_registry: CollectorRegistry | None = None,
        serves_documentation: bool = True,
        auth_section: str | None = None,
        select_interfaces: InterfaceSelector | None = None,
    ) -> tuple[Recipe, RestDeclaration]:
        """Validate ``app.rest``, discover, add the YAML routes and prune the CRUD ones.

        The one composition of every HTTP runtime, so the configuration, the
        authentication, discovery and the CRUD gating have one source of truth.

        Args:
            project: What the entry point composes from.
            authenticator: Custom authentication mechanism; requires
                ``app.rest.auth.custom: true``.
            metrics_registry: Prometheus registry of the metrics; the global one
                when ``None``.
            serves_documentation: Whether the transport serves the docs, schema,
                metrics and health paths. The default authentication exclusions
                are those paths, so they are none when it does not; an explicit
                ``exclude_paths`` is honoured as written either way.
            auth_section: Dot-path of a section with the ``app.rest.auth``
                schema that replaces it.
            select_interfaces: Narrows the served interfaces; every one when ``None``.

        Raises:
            ConfigError: When ``app.rest``, the authentication or an SQL
                endpoint is misdeclared; before any discovery.
            RestInterfaceConfigError: When a YAML interface or disabled route
                is malformed.
            RuntimeError: When discovery finds nothing to serve, or a CRUD
                route cannot be served by the backend.
        """
        ctx = project.config
        rest_cfg = _RestConfig.from_context(ctx)
        middleware = rest_cfg.resolve_middleware()
        metrics = _RestMetrics(project.observability_config.prometheus, metrics_registry)
        auth_cfg = (
            rest_cfg.auth if auth_section is None else ctx.section(auth_section, _RestAuthConfig)
        )
        auth = _resolve_authentication(
            auth_cfg,
            authenticator,
            rest_cfg.documentation_paths(metrics) if serves_documentation else (),
        )
        _require_deployed_jwt_claims(ctx, project.environment, auth.jwt_config)
        _check_sql_section(ctx, auth)
        served = RestRoutes(project, select_interfaces)
        declared = cls(
            name=project.app.name,
            rest=rest_cfg,
            auth=auth,
            metrics=metrics,
            routes=served.sources,
            middleware=middleware,
        )
        recipe = Recipe(
            profile=SERVER_PROFILE,
            discovered=served.components,
            default_store_plugin=SQLALCHEMY_BACKEND,
            check_scope=CheckScope(required=frozenset({ConfigSection.APP_REST})),
            agents=True,
            log_runtime=LogRuntime.FASTAPI,
            execution_observer=metrics.build_execution_observer(),
            pool_metrics=metrics.build_pool_metrics(project.app.name),
        )
        return recipe, declared


class FastAPIRuntime:
    """Serve a composed application over HTTP with FastAPI.

    One instance composes one application: :meth:`recipe` keeps the
    authentication and routes it resolves for :meth:`mount`.

    Args:
        metrics_registry: Prometheus registry for the middleware and the
            scrape endpoint; the global one when ``None``.
        authenticator: Custom authentication mechanism; requires
            ``app.rest.auth.custom: true``.
    """

    def __init__(
        self,
        *,
        metrics_registry: CollectorRegistry | None = None,
        authenticator: Authenticator | None = None,
    ) -> None:
        self._metrics_registry = metrics_registry
        self._authenticator = authenticator
        self._declared: RestDeclaration | None = None

    def recipe(self, project: Project) -> Recipe:
        """Validate ``app.rest``, discover, add the YAML routes and prune the CRUD ones.

        Raises:
            ConfigError: When ``app.rest``, the authentication or an SQL
                endpoint is misdeclared; before any discovery.
            RestInterfaceConfigError: When a YAML interface or disabled route
                is malformed.
            RuntimeError: When discovery finds nothing to serve, or a CRUD
                route cannot be served by the backend.
            CompositionStateError: When this instance already composed an
                application.
        """
        if self._declared is not None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_ALREADY_COMPOSED.issue(component="FastAPIRuntime")
            )
        recipe, self._declared = RestDeclaration.compose(
            project,
            authenticator=self._authenticator,
            metrics_registry=self._metrics_registry,
        )
        return recipe

    def mount(self, application: Application) -> FastAPI:
        """Mount routes, authentication, health, SQL and agent endpoints on *application*.

        Raises:
            CompositionStateError: When :meth:`recipe` has not run on this instance.
        """
        if self._declared is None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_RECIPE_MISSING.issue(component="FastAPIRuntime")
            )
        declared = self._declared
        rest_cfg, auth = declared.rest, declared.auth

        @asynccontextmanager
        async def lifespan(_: FastAPI) -> AsyncGenerator[None]:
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
        mount_health(app, application.readiness_probes())
        declared.mount_request_stack(app, scrape_app=app)
        sql = application.sql
        if sql.config is not None:
            mount_sql_endpoints(
                app,
                service=sql.service,
                config=sql.config,
                authenticator=auth.authenticator,
                observability=application.observability,
            )
            _warn_sql_endpoints(sql.config, auth)
        _bind_agent_surfaces(app, application.ai, auth, application.observability)
        setattr(
            app.state,
            INTROSPECTION_STATE_ATTR,
            declared.build_introspection(application.ai),
        )
        reject_health_collision(app)
        verify_exclusion_paths(app, auth.exclude_paths)
        declared.warn_anonymous_schema()
        return app
