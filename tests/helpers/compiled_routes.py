"""Compile and mount Python REST interfaces, for the REST and FastAPI unit tests."""

from __future__ import annotations

from typing import Any, Protocol

import pytest
from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.observability.observability import Observability
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.http.fastapi.rest.router import FastAPIRouter
from loom.http.fastapi.runtime import CompiledApi
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.model import RestInterface
from loom.rest.selection import RouteSelection, RouteSources


class SelectRoutes(Protocol):
    """Select every route of Python *interfaces*, as one composition serving them all."""

    def __call__(self, *interfaces: type[RestInterface[Any]]) -> RouteSelection: ...


class CompileColumns(Protocol):
    def __call__(self, *interfaces: type[RestInterface[Any]]) -> list[CompiledRoute]: ...


class MountedApp(Protocol):
    def __call__(
        self, interface: type[RestInterface[Any]], *, identity: Identity | None = None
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
    """Mount an interface with an optional fixed caller identity."""

    def build(interface: type[RestInterface[Any]], *, identity: Identity | None = None) -> FastAPI:
        routes = compile_columns(interface)
        compiler = UseCaseCompiler()
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        factory = UseCaseFactory(container)
        use_cases = [route.route.use_case for route in routes]
        for use_case in use_cases:
            compiler.compile(use_case)
        for use_case in use_cases:
            factory.register(use_case)
        app = FastAPI()
        components = FastAPIRouter(
            app, factory, UseCaseExecutor(compiler), Observability.noop()
        ).mount(routes)
        if components:
            CompiledApi._register_openapi_components(app, components)
        if identity is not None:

            @app.middleware("http")
            async def acting_as(request: Request, call_next: RequestResponseEndpoint) -> Response:
                token = set_identity(identity)
                try:
                    return await call_next(request)
                finally:
                    reset_identity(token)

        return app

    return build
