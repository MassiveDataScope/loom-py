"""FastAPI application factory.

:func:`create_fastapi_app` is the composition root that wires together the
kernel and REST interface declarations into a runnable
``FastAPI`` instance.

It is intentionally kept thin — route validation happens during
:class:`~loom.rest.compiler.RestInterfaceCompiler` compilation, the cursor-key
check in :meth:`CompiledApi.from_kernel` (both fail-fast at startup; a route that merely lets
callers choose cursor pages is refused per request without a key), and all request
handling is delegated to :func:`~loom.rest.fastapi.router.mount_interfaces`.

An application normally gets it through :func:`~loom.composition.create_app`,
which composes the kernel from configuration. Directly::

    kernel = create_kernel(
        config=cfg,
        use_cases=[CreateOrderUseCase, GetOrderUseCase],
        modules=[register_repositories],
    )
    app = create_fastapi_app(
        kernel,
        RouteSources(python=[OrderRestInterface]),
        observability=Observability.noop(),
        title="Orders API",
        version="1.0.0",
    )
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI

from loom.core.bootstrap.kernel import Kernel
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import InvalidType
from loom.core.observability.observability import Observability
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.cursor import CURSORS_SECTION
from loom.core.stores.repository.query import PaginationMode
from loom.core.use_case.factory import UseCaseFactory
from loom.rest.compiler import (
    CompiledRoute,
    InterfaceCompilationError,
    RestInterfaceCompiler,
    RouteSources,
)
from loom.rest.fastapi._errors import register_error_handlers
from loom.rest.fastapi.router import mount_interfaces
from loom.rest.model import RestApiDefaults

_MiddlewareClass = Any


@dataclass(frozen=True)
class CompiledApi:
    """The compiled routes of an application, and what runs their use cases.

    Args:
        routes: Fully resolved routes, in mounting order.
        factory: Builds the use case of each request.
        executor: Drives the use-case pipeline.
        defaults: Policy used to resolve the compiled routes.
    """

    routes: tuple[CompiledRoute, ...]
    factory: UseCaseFactory
    executor: UseCaseExecutor
    defaults: RestApiDefaults

    @classmethod
    def from_kernel(
        cls,
        kernel: Kernel,
        routes: RouteSources,
        *,
        defaults: RestApiDefaults | None = None,
    ) -> CompiledApi:
        """Compile *routes* against *kernel*, as every HTTP transport serves them.

        Raises:
            TypeError: If *routes* is not a ``RouteSources``.
            InterfaceCompilationError: If any interface fails structural validation,
                or a route declares ``pagination: cursor`` while no cursor key is
                configured under ``stores.settings.cursors``.
        """
        if not isinstance(routes, RouteSources):
            raise InvalidType(
                "REST compilation requires routes as RouteSources, "
                f"got {type(routes).__name__}. Pass RouteSources(python=[...])."
            )
        policy = defaults if defaults is not None else RestApiDefaults()
        compiled = RestInterfaceCompiler(kernel.compiler, defaults=policy).compile_sources(routes)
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
        )

    def mount_fastapi(
        self,
        *,
        observability: Observability | None = None,
        middleware: Sequence[_MiddlewareClass] = (),
        **fastapi_kwargs: Any,
    ) -> FastAPI:
        """Bind the compiled routes and their OpenAPI schemas to FastAPI."""
        runtime = observability or Observability.noop()
        app = FastAPI(**fastapi_kwargs)
        register_error_handlers(app)

        for mw_class in middleware:
            app.add_middleware(mw_class)

        component_registry = mount_interfaces(
            app,
            self.routes,
            self.factory,
            self.executor,
            observability=runtime,
        )
        if component_registry:
            self._register_openapi_components(app, component_registry)

        return app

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


def create_fastapi_app(
    kernel: Kernel,
    routes: RouteSources,
    *,
    observability: Observability | None = None,
    middleware: Sequence[_MiddlewareClass] = (),
    defaults: RestApiDefaults | None = None,
    **fastapi_kwargs: Any,
) -> FastAPI:
    """Create a FastAPI application from a kernel and REST interfaces.

    Compiles all ``RestInterface`` declarations via
    :class:`~loom.rest.compiler.RestInterfaceCompiler`, binds each compiled
    route to the ``FastAPI`` instance, and returns the ready application.

    Compilation is fail-fast: any structural error (missing use-case plan,
    duplicate route, missing prefix) raises
    :class:`~loom.rest.compiler.InterfaceCompilationError` before the app
    starts accepting requests.

    Args:
        kernel: The :class:`~loom.core.bootstrap.kernel.Kernel` built by
            :func:`~loom.core.bootstrap.kernel.create_kernel`.
        routes: Which interfaces to mount and from which origin — see
            :class:`~loom.rest.compiler.RouteSources`. ``routes.config``
            compiles after ``routes.python``, deterministically; a
            ``(method, path)`` collision between the two aborts naming both
            — neither side takes precedence. ``routes.disabled`` is applied
            to ``routes.python`` before the merge, so a disabled Python
            route can be redeclared in ``routes.config`` without colliding
            with itself; an entry matching no Python-declared route aborts
            startup instead of doing nothing.
        observability: Shared runtime used to emit lifecycle events
            around each request.
        middleware: ASGI middleware classes to register on the application.
            Added in declaration order (first = outermost wrapper).
            Accepts any class compatible with ``FastAPI.add_middleware``.
            Example::

                from loom.rest.middleware import TraceIdMiddleware
                from loom.prometheus import PrometheusMiddleware

                app = create_fastapi_app(
                    kernel,
                    RouteSources(python=[...]),
                    observability=Observability.noop(),
                    middleware=[TraceIdMiddleware, PrometheusMiddleware],
                )
        defaults: Global REST API defaults (pagination mode, profile policy).
            Falls back to :class:`~loom.rest.model.RestApiDefaults` when not
            provided.
        **fastapi_kwargs: Additional keyword arguments forwarded to the
            ``FastAPI`` constructor (e.g. ``title``, ``version``,
            ``docs_url``).

    Returns:
        Configured :class:`fastapi.FastAPI` instance ready to serve requests.

    Raises:
        InterfaceCompilationError: If any interface fails structural validation.
        TypeError: If *routes* is not a ``RouteSources``.

    Example::

        app = create_fastapi_app(
            kernel,
            RouteSources(python=[UserRestInterface, OrderRestInterface]),
            defaults=RestApiDefaults(pagination_mode=PaginationMode.CURSOR),
            observability=Observability.noop(),
            title="My API",
            version="2.0.0",
        )
    """
    api = CompiledApi.from_kernel(kernel, routes, defaults=defaults)
    return api.mount_fastapi(observability=observability, middleware=middleware, **fastapi_kwargs)
