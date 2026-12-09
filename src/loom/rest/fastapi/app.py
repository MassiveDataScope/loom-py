"""Compile a REST application and mount its routes, errors and schemas on FastAPI."""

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
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.fastapi._errors import register_error_handlers
from loom.rest.fastapi.router import FastAPIRouter
from loom.rest.model import RestApiDefaults
from loom.rest.selection import InterfaceCompilationError, RouteSelection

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
        routes: RouteSelection,
        *,
        defaults: RestApiDefaults | None = None,
    ) -> CompiledApi:
        """Compile *routes* against *kernel*, as every HTTP transport serves them.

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

        for mw_class in reversed(middleware):
            app.add_middleware(mw_class)

        component_registry = FastAPIRouter(app, self.factory, self.executor, runtime).mount(
            self.routes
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
