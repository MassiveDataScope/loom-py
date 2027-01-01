"""Compile and mount Python REST interfaces, for the REST and FastAPI unit tests."""

from __future__ import annotations

from typing import Any, Protocol

import pytest
from fastapi import FastAPI

from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.http.fastapi.runtime import CompiledApi
from loom.rest._compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest._selection import RouteSelection, RouteSources
from loom.rest.model import RestApiDefaults, RestInterface
from loom.testing import make
from tests.helpers.asgi import FixedIdentityMiddleware


class SelectRoutes(Protocol):
    """Select every route of Python *interfaces*, as one composition serving them all."""

    def __call__(self, *interfaces: type[RestInterface[Any]]) -> RouteSelection: ...


class CompileColumns(Protocol):
    def __call__(self, *interfaces: type[RestInterface[Any]]) -> list[CompiledRoute]: ...


class MountedApp(Protocol):
    """Serve one interface as :meth:`CompiledApi.mount_fastapi` does, optionally as a caller."""

    def __call__(
        self,
        interface: type[RestInterface[Any]],
        *,
        identity: Identity | None = None,
        factory: UseCaseFactory | None = None,
        **mount_options: Any,
    ) -> FastAPI: ...


@pytest.fixture
def select_routes() -> SelectRoutes:
    def select(*interfaces: type[RestInterface[Any]]) -> RouteSelection:
        return RouteSources.from_interfaces(python=interfaces).select_routes()

    return select


@pytest.fixture
def compile_columns(select_routes: SelectRoutes) -> CompileColumns:
    def compile_them(*interfaces: type[RestInterface[Any]]) -> list[CompiledRoute]:
        compiler = UseCaseCompiler()
        for interface in interfaces:
            for route in interface.declared_routes():
                compiler.compile(route.use_case)
        rest = RestInterfaceCompiler(compiler)
        return [
            route
            for interface in interfaces
            for route in rest.compile_selection(select_routes(interface))
        ]

    return compile_them


@pytest.fixture
def mounted_app(compile_columns: CompileColumns) -> MountedApp:
    """Mount an interface with an optional fixed caller identity and use case factory."""

    def build(
        interface: type[RestInterface[Any]],
        *,
        identity: Identity | None = None,
        factory: UseCaseFactory | None = None,
        **mount_options: Any,
    ) -> FastAPI:
        routes = compile_columns(interface)
        compiler = UseCaseCompiler()
        builder = factory or UseCaseFactory(
            LoomContainer(classify_key=classify_key, implicit=main_repository)
        )
        for route in routes:
            compiler.compile(route.route.use_case)
            builder.register(route.route.use_case)
        app = make(
            CompiledApi,
            routes=tuple(routes),
            factory=builder,
            executor=UseCaseExecutor(compiler),
            defaults=make(RestApiDefaults),
        ).mount_fastapi(**mount_options)
        if identity is not None:
            app.add_middleware(FixedIdentityMiddleware, identity=identity)

        return app

    return build
