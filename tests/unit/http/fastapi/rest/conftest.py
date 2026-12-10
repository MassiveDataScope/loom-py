"""Fixtures shared by the REST route binding unit tests."""

from __future__ import annotations

import asyncio
import types
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.routing import Route

from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.core.stores.repository.query import QuerySpec
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.markers import Caller
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.error_handlers import register_error_handlers
from loom.http.fastapi.rest.router import FastAPIRouter
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from loom.testing import LambdaTestClient, make
from tests.helpers.asgi import HeaderIdentityMiddleware
from tests.helpers.compiled_routes import MountedApp, SelectRoutes
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.helpers.openapi import InterfaceDocument, OpenApiDocument
from tests.unit.http.doubles import AsgiClient, JwtSection
from tests.unit.http.fastapi.doubles import ServeConfig
from tests.unit.http.fastapi.rest.doubles import (
    INTERNAL_TOKEN,
    PUBLIC_APP_SOURCE,
    EntryClient,
    InterfaceFor,
    ItemsClient,
    LateMarkers,
    MountedEndpoints,
    NamedPayload,
    QueryLog,
    RecordingFactory,
    RefusedRunInterface,
    RestClient,
    Whoami,
)

_ENTRY_FILTERS = (
    "code",
    "rank",
    "quota",
    "active",
    "tone",
    "phase",
    "due",
    "seen_at",
    "sort_order",
    "nickname",
)


@pytest.fixture
def mounted_endpoints(mounted_app: MountedApp) -> MountedEndpoints:
    def select(interface: type[RestInterface[Any]], path: str) -> list[Callable[..., object]]:
        return [
            route.endpoint
            for route in mounted_app(interface).routes
            if isinstance(route, Route) and route.path == path
        ]

    return select


@pytest.fixture
def rest_client(mounted_app: MountedApp) -> RestClient:
    def client(
        interface: type[RestInterface[Any]],
        *,
        raise_server_exceptions: bool = True,
        factory: UseCaseFactory | None = None,
    ) -> TestClient:
        app = mounted_app(interface, factory=factory)
        return TestClient(app, raise_server_exceptions=raise_server_exceptions)

    return client


@pytest.fixture
def interface_for() -> InterfaceFor:
    def declare(
        use_case: type[UseCase[Any, Any]],
        *,
        prefix: str = "/items",
        method: str = "GET",
        path: str = "/",
        **settings: object,
    ) -> type[RestInterface[Any]]:
        route = make(RestRoute, use_case=use_case, method=method, path=path)
        namespace = {"prefix": prefix, "routes": (route,), **settings}
        return types.new_class(
            f"{use_case.__name__}Interface",
            (RestInterface[Any],),
            exec_body=lambda body: body.update(namespace),
        )

    return declare


@pytest.fixture
def query_log() -> QueryLog:
    return QueryLog()


@pytest.fixture
def entry_client(
    mounted_app: MountedApp, interface_for: InterfaceFor, query_log: QueryLog
) -> EntryClient:
    def client(use_case: type[UseCase[Any, Any]]) -> TestClient:
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        container.register_instance(QueryLog, query_log)
        interface = interface_for(
            use_case, prefix="/entries", filterable=_ENTRY_FILTERS, sortable=("seen_at",)
        )
        app = mounted_app(interface, factory=UseCaseFactory(container))
        return TestClient(app, raise_server_exceptions=False)

    return client


@pytest.fixture
def recording_factory() -> RecordingFactory:
    return RecordingFactory()


@pytest.fixture
async def whoami(mounted_app: MountedApp, asgi_client: AsgiClient) -> AsyncIterator[Whoami]:
    """Ask, on one open client, an identity route behind the header identity middleware."""

    class WhoAmIUseCase(UseCase[Any, dict[str, str]]):
        """Reports the caller the executor injected."""

        async def execute(self, caller: Identity = Caller()) -> dict[str, str]:
            await asyncio.sleep(0)
            return {"subject": caller.subject, "mechanism": caller.mechanism}

    class WhoAmIInterface(RestInterface[str]):
        prefix = "/whoami"
        routes = (make(RestRoute, use_case=WhoAmIUseCase, method="GET", path="/"),)

    app = mounted_app(WhoAmIInterface)
    app.add_middleware(HeaderIdentityMiddleware)
    async with asgi_client(app) as client:

        async def ask(headers: dict[str, str]) -> dict[str, str]:
            return dict((await client.get("/whoami/", headers=headers)).json())

        yield ask


@pytest.fixture
def refused_run_interface(interface_for: InterfaceFor) -> RefusedRunInterface:
    def declare(code: AgentRunErrorCode) -> type[RestInterface[Any]]:
        class RefusedRunUseCase(UseCase[Any, None]):
            """Fails as the agent run it delegates to failed."""

            async def execute(self) -> None:
                raise AgentRunError(code, "agent 'triage' requires an authenticated caller")

        return interface_for(RefusedRunUseCase, prefix="/runs")

    return declare


@pytest.fixture
def late_markers() -> Iterator[type[LateMarkers]]:
    """``LateMarkers`` with markers assigned after the class exists, restored afterwards."""
    declared = LateMarkers.__command_fields__
    LateMarkers.__command_fields__ = INTERNAL_TOKEN
    yield LateMarkers
    LateMarkers.__command_fields__ = declared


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


@pytest.fixture
def public_project(fixture_project: ProjectFactory, jwt_section: JwtSection) -> str:
    """:data:`PUBLIC_APP_SOURCE` under JWT, plus ``/yaml-items``: its auto-CRUD declared in YAML."""
    path = Path(
        fixture_project(source=PUBLIC_APP_SOURCE, rest={**NO_DOCS, "auth": {"jwt": jwt_section()}})
    )
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    config["app"]["rest"]["interfaces"] = {
        "yaml_items": {
            "prefix": "/yaml-items",
            "auto": True,
            "model": f"{config['app']['packages'][0]}:Item",
            "include": ["create", "get", "list"],
            "public": ["list", "get"],
        }
    }
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(path)


@pytest.fixture
def public_client(serve_config: ServeConfig, public_project: str) -> TestClient | LambdaTestClient:
    """A client of :func:`public_project`, served by each runtime."""
    return serve_config(public_project)
