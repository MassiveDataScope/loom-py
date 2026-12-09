"""Fixtures shared by the REST route binding unit tests."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.routing import Route

from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.observability.observability import Observability
from loom.core.stores.repository.query import QuerySpec
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.error_handlers import register_error_handlers
from loom.http.fastapi.rest.router import FastAPIRouter
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from loom.testing import make
from tests.helpers.compiled_routes import (
    MountedApp,
    SelectRoutes,
)
from tests.helpers.openapi import InterfaceDocument, OpenApiDocument
from tests.unit.http.fastapi.rest.doubles import ItemsClient, NamedPayload


@pytest.fixture
def mounted_endpoints(
    mounted_app: MountedApp,
) -> Callable[[type[RestInterface[Any]], str], list[Callable[..., object]]]:
    def select(interface: type[RestInterface[Any]], path: str) -> list[Callable[..., object]]:
        return [
            route.endpoint
            for route in mounted_app(interface).routes
            if isinstance(route, Route) and route.path == path
        ]

    return select


@pytest.fixture
def items_client(select_routes: SelectRoutes) -> ItemsClient:
    class ListItemsUseCase(UseCase[Any, dict[str, int]]):
        """Report the pagination the router resolved."""

        read_only = True

        async def execute(self, query: QuerySpec) -> dict[str, int]:
            await asyncio.sleep(0)
            return {"limit": query.limit, "page": query.page}

    class ItemsInterface(RestInterface[str]):
        prefix = "/items"
        routes = (make(RestRoute, use_case=ListItemsUseCase, method="GET", path="/"),)

    def build(*, max_limit: int = 1000) -> TestClient:
        compiler = UseCaseCompiler()
        compiler.compile(ListItemsUseCase)
        factory = UseCaseFactory(LoomContainer(classify_key=classify_key, implicit=main_repository))
        factory.register(ListItemsUseCase)
        app = FastAPI()
        register_error_handlers(app)
        defaults = make(RestApiDefaults, max_limit=max_limit)
        FastAPIRouter(app, factory, UseCaseExecutor(compiler), Observability.noop()).mount(
            RestInterfaceCompiler(compiler, defaults=defaults).compile_selection(
                select_routes(ItemsInterface)
            )
        )
        return TestClient(app, raise_server_exceptions=False)

    return build


@pytest.fixture
def validated_body_client() -> TestClient:
    app = FastAPI()
    register_error_handlers(app)

    @app.post("/payload")
    async def payload(body: NamedPayload) -> dict[str, str]:
        return {"name": body.name}

    return TestClient(app)


@pytest.fixture
def openapi_document(mounted_app: MountedApp) -> InterfaceDocument:
    """Read the OpenAPI document an app mounting one interface serves."""

    def read(interface: type[RestInterface[Any]]) -> OpenApiDocument:
        return OpenApiDocument.served_by(TestClient(mounted_app(interface)))

    return read
