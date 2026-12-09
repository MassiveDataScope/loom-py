"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

import asyncio
import sys
import types
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import TYPE_CHECKING, Any, Protocol, Unpack

import pydantic
import pytest
from fastapi import FastAPI, Request, Response
from fastapi.testclient import TestClient
from httpx2 import Response as ClientResponse
from starlette.middleware.base import RequestResponseEndpoint
from starlette.routing import Route

from loom.composition import Application, Project
from loom.core.command import Command
from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.model import BaseModel, ColumnField
from loom.core.observability.observability import Observability
from loom.core.stores.repository.capabilities import (
    Creatable,
    Deletable,
    Listable,
    Readable,
    Updatable,
)
from loom.core.stores.repository.query import QuerySpec
from loom.core.stores.repository.registration import classify_key
from loom.core.stores.repository.registry import repository_for
from loom.core.tracing import get_trace_id
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from loom.http.asgi import BodySizeLimitMiddleware
from loom.rest.auth.abc import Authenticator
from loom.rest.autocrud import GeneratedCrud
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.config import RestRouteConfig
from loom.rest.fastapi._errors import register_error_handlers
from loom.rest.fastapi.app import CompiledApi
from loom.rest.fastapi.auto import create_app
from loom.rest.fastapi.router import FastAPIRouter
from loom.rest.fastapi.runtime import FastAPIRuntime
from loom.rest.middleware import TraceIdMiddleware
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from loom.rest.selection import RouteSelection, RouteSources
from loom.testing import make
from tests.helpers.composition import (
    ProjectFactory,
    application_openings,
    composition_project,
    fixture_project,
)
from tests.helpers.served_error import ServedError
from tests.unit.rest._composition import store_context
from tests.unit.rest._fixture_app import write_project
from tests.unit.rest.doubles import (
    BUILDS,
    Book,
    CompileBooks,
    CompileColumns,
    CompileRoute,
    CorsClient,
    CreateUserUseCase,
    GetReport,
    GetUserUseCase,
    ItemsClient,
    ListUsersUseCase,
    MountedApp,
    PrepareRoute,
    ReportUseCase,
    RestInterfaceFactory,
    RestInterfaceOptions,
    SelectRoutes,
)

if TYPE_CHECKING:
    from tests.unit.rest.test_fastapi_auto_persistence import _RecordingBackend


__all__ = ["application_openings", "fixture_project", "served_error"]


@pytest.fixture
def ping_route_config() -> RestRouteConfig:
    """Declare the GET route used by the REST config tests."""
    from tests.unit.rest.test_rest_config import PingUseCase

    reference = f"{PingUseCase.__module__}:{PingUseCase.__name__}"
    return make(RestRouteConfig, use_case=reference, method="GET", path="/")


@pytest.fixture
def served_error() -> ServedError:
    """An application raising a given error, with its wire and handler observations."""
    return ServedError()


@pytest.fixture
def use_case_compiler() -> UseCaseCompiler:
    compiler = UseCaseCompiler()
    for use_case in (CreateUserUseCase, GetUserUseCase, ListUsersUseCase):
        compiler.compile(use_case)
    return compiler


@pytest.fixture
def rest_compiler(use_case_compiler: UseCaseCompiler) -> RestInterfaceCompiler:
    return RestInterfaceCompiler(use_case_compiler)


@pytest.fixture
def select_routes() -> SelectRoutes:
    def select(*interfaces: type[RestInterface[Any]]) -> RouteSelection:
        return RouteSources.from_interfaces(python=interfaces).select_routes()

    return select


@pytest.fixture
def rest_interface() -> RestInterfaceFactory:
    """Declare an interface under ``/users``; ``prefix=None`` or no routes inherits them."""

    def declare(
        *routes: RestRoute,
        prefix: str | None = "/users",
        name: str = "IFace",
        model: type[Any] = str,
        **attrs: Unpack[RestInterfaceOptions],
    ) -> type[RestInterface[Any]]:
        namespace: dict[str, object] = {**attrs}
        if prefix is not None:
            namespace["prefix"] = prefix
        if routes:
            namespace["routes"] = routes
        return types.new_class(
            name,
            (types.GenericAlias(RestInterface, model),),
            exec_body=lambda ns: ns.update(namespace),
        )

    return declare


@pytest.fixture
def compile_books(
    rest_interface: RestInterfaceFactory, compile_columns: CompileColumns
) -> CompileBooks:
    def compile_one(
        *routes: RestRoute, **attrs: Unpack[RestInterfaceOptions]
    ) -> list[CompiledRoute]:
        return compile_columns(rest_interface(*routes, prefix="/books", model=Book, **attrs))

    return compile_one


@pytest.fixture
def prepare_route(rest_interface: RestInterfaceFactory) -> PrepareRoute:
    def prepare(
        use_case: type[UseCase[Any, Any]], *, status_code: int = 200
    ) -> tuple[RestInterfaceCompiler, type[RestInterface[Any]]]:
        compiler = UseCaseCompiler()
        compiler.compile(use_case)
        route = make(
            RestRoute,
            use_case=use_case,
            method="GET",
            path="/{item_id}/children",
            status_code=status_code,
        )
        return RestInterfaceCompiler(compiler), rest_interface(route, prefix="/items", model=Any)

    return prepare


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
def compile_route(
    rest_interface: RestInterfaceFactory, compile_columns: CompileColumns
) -> CompileRoute:
    """Build and compile one route with stable method and path defaults."""

    def compile_one(
        use_case: type[UseCase[Any, Any]], *, sortable: tuple[str, ...] | None = None
    ) -> CompiledRoute:
        route = make(RestRoute, use_case=use_case, method="GET", path="/", sortable=sortable)
        (compiled,) = compile_columns(
            rest_interface(route, prefix="/parcels", name="Parcels", model=Any)
        )
        return compiled

    return compile_one


@pytest.fixture
def cors_client(fixture_project: ProjectFactory) -> CorsClient:
    def client(
        cors: dict[str, Any] | None = None, authenticator: Authenticator | None = None
    ) -> TestClient:
        rest: dict[str, Any] = {}
        if cors is not None:
            rest["cors"] = cors
        if authenticator is not None:
            rest["auth"] = {"custom": True}
        path = fixture_project(rest=rest, route_path="")
        return TestClient(create_app(path, authenticator=authenticator, environment="test"))

    return client


_CAPABILITY_SCAN = "rest_capability_scan"


class InstallCapabilityDiscovery(Protocol):
    def __call__(self, *interfaces: type, models: tuple[type[BaseModel], ...] = ()) -> None: ...


@pytest.fixture
def discover(monkeypatch: pytest.MonkeyPatch) -> InstallCapabilityDiscovery:
    """Provide the capability tests with an explicit discovery result."""
    from tests.unit.rest.test_autocrud_capabilities import CapabilityRecord

    def install(*interfaces: type, models: tuple[type[BaseModel], ...] = ()) -> None:
        module = types.ModuleType(interfaces[0].__module__)
        module.__dict__.update(
            {cls.__name__: cls for cls in (*interfaces, *(models or (CapabilityRecord,)))}
        )
        monkeypatch.setitem(sys.modules, _CAPABILITY_SCAN, module)

    return install


@pytest.fixture
def capability_scan_config(tmp_path: Path) -> str:
    """Select the capability test module in a second application config file."""
    path = tmp_path / "capability-scan.yaml"
    path.write_text(f"app:\n  packages: [{_CAPABILITY_SCAN}]\n", encoding="utf-8")
    return str(path)


class ComposeRest(Protocol):
    def __call__(
        self, store: Mapping[str, object], *, runtime: FastAPIRuntime | None = None
    ) -> Application: ...


@pytest.fixture
def compose_rest() -> ComposeRest:
    """Compose the capability test app with the selected default store."""

    def compose(
        store: Mapping[str, object], *, runtime: FastAPIRuntime | None = None
    ) -> Application:
        config = store_context(store, app={"name": "demo", "packages": [_CAPABILITY_SCAN]})
        return composition_project(config).compose(runtime or FastAPIRuntime())

    return compose


RestrictedRecord = Callable[[str], tuple[type[BaseModel], type[RestInterface[Any]]]]


@pytest.fixture
def restricted_record() -> RestrictedRecord:
    """Declare one repository whose MRO omits exactly the requested capability."""
    capabilities = {
        "create": Creatable,
        "get": Readable,
        "list": Listable,
        "update": Updatable,
        "delete": Deletable,
    }

    def build(operation: str) -> tuple[type[BaseModel], type[RestInterface[Any]]]:
        class Record(BaseModel):
            __tablename__ = "restricted_records"

            id: int = ColumnField(primary_key=True)

        bases = tuple(
            protocol[Record] for key, protocol in capabilities.items() if key != operation
        )
        repository_for(Record)(types.new_class("RestrictedRepository", bases))

        class Interface(RestInterface[Record]):
            prefix = "/records"
            auto = True

        return Record, Interface

    return build


@pytest.fixture
def yaml_discovered_use_case(monkeypatch: pytest.MonkeyPatch) -> Project:
    """A YAML route names a discovered use case whose main model is outside the scan."""
    from tests.unit.rest.test_autocrud_capabilities import CapabilityRecord

    class RecordLabel(UseCase[CapabilityRecord, str]):
        read_only = True

        def __init__(self) -> None:
            super().__init__()

        async def execute(self) -> str:
            return "Sample"

    package = "_yaml_use_case_scan"
    module = types.ModuleType(__name__)
    module.RecordLabel = RecordLabel
    monkeypatch.setitem(sys.modules, package, module)
    return composition_project(
        store_context(
            app={
                "name": "records",
                "packages": [package],
                "job_service": "inline",
                "rest": {
                    "interfaces": {
                        "records": {
                            "prefix": "/records",
                            "routes": [
                                {"method": "GET", "path": "/", "use_case": f"{package}:RecordLabel"}
                            ],
                        }
                    }
                },
            }
        )
    )


@pytest.fixture
def concurrent_crud() -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """Block both cold builders after their cache read and before publication."""
    gate = Barrier(2, timeout=5)

    class Record(BaseModel):
        __tablename__ = "concurrent_records"

        id: int = ColumnField(primary_key=True)

    class SynchronizedCrud(GeneratedCrud):
        def create_input(self) -> type[Command]:
            gate.wait()
            return super().create_input()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(SynchronizedCrud(Record).use_cases)
        second = pool.submit(SynchronizedCrud(Record).use_cases)
        return first.result(), second.result()


@pytest.fixture
def discovery_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[[Mapping[str, object] | None, str], Project]:
    """Compose with a scanned interface whose model is defined outside its package."""
    monkeypatch.syspath_prepend(str(tmp_path))

    def project(store: Mapping[str, object] | None, interface: str) -> Project:
        package = f"rest_discovery_{tmp_path.name}"
        (tmp_path / f"{package}.py").write_text(
            "from loom.rest.model import RestInterface, RestRoute\n"
            "from loom.testing import make\n"
            "from tests.unit.rest.doubles import CreateUserUseCase\n"
            "from tests.unit.rest.test_fastapi_auto_persistence import PersistenceNoneRecord\n"
            + interface,
            encoding="utf-8",
        )
        ctx = store_context(
            store, app={"name": "demo", "packages": [package], "job_service": "inline"}
        )
        return composition_project(ctx, code_path=tmp_path)

    return project


@pytest.fixture
def recording_store(tmp_path: Path) -> type[_RecordingBackend]:
    from tests.unit.rest.test_fastapi_auto_persistence import _RecordingBackend

    metadata = tmp_path / "recording-1.0.dist-info"
    metadata.mkdir()
    (metadata / "entry_points.txt").write_text(
        f"[loom.stores.plugins]\nrecording = {_RecordingBackend.__module__}:_RecordingBackend\n",
        encoding="utf-8",
    )
    _RecordingBackend.events.clear()
    _RecordingBackend.contexts.clear()
    path = write_project(tmp_path, store={"backend": "recording"})
    assert create_app(path, environment="test") is not None
    return _RecordingBackend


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
def tenant_route_app() -> FastAPI:
    app = FastAPI()

    @app.get("/{tenant}")
    async def tenant(tenant: str) -> dict[str, str]:
        return {"tenant": tenant}

    return app


@pytest.fixture
def echo_app() -> Callable[[int], FastAPI]:
    def build(max_bytes: int) -> FastAPI:
        app = FastAPI()

        @app.post("/echo")
        async def echo(payload: dict[str, Any]) -> dict[str, int]:
            return {"size": len(payload.get("blob", ""))}

        app.add_middleware(BodySizeLimitMiddleware, max_bytes=max_bytes)
        return app

    return build


@pytest.fixture
def streamed_request() -> Callable[[list[bytes], str], tuple[Request, list[dict[str, Any]]]]:
    """Deliver request chunks and expose the messages that remain unread."""

    def build(chunks: list[bytes], content_length: str) -> tuple[Request, list[dict[str, Any]]]:
        unread: list[dict[str, Any]] = [
            {"type": "http.request", "body": chunk, "more_body": True} for chunk in chunks
        ]
        unread.append({"type": "http.request", "body": b"", "more_body": False})

        async def receive() -> dict[str, Any]:
            return unread.pop(0)

        headers = [(b"content-length", content_length.encode())]
        return Request({"type": "http", "headers": headers}, receive), unread

    return build


@pytest.fixture
def unused_receive() -> Callable[[], Awaitable[dict[str, Any]]]:
    async def receive() -> dict[str, Any]:
        return {"type": "lifespan.startup"}

    return receive


@pytest.fixture
def unused_send() -> Callable[[dict[str, Any]], Awaitable[None]]:
    async def send(message: dict[str, Any]) -> None:
        """Discard outbound ASGI messages."""

    return send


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


class _Payload(pydantic.BaseModel):
    name: str


@pytest.fixture
def validated_body_client() -> TestClient:
    app = FastAPI()
    register_error_handlers(app)

    @app.post("/payload")
    async def payload(body: _Payload) -> dict[str, str]:
        return {"name": body.name}

    return TestClient(app)


@pytest.fixture
def trace_client() -> TestClient:
    app = FastAPI()

    @app.get("/trace")
    async def trace() -> dict[str, str | None]:
        return {"trace_id": get_trace_id()}

    app.add_middleware(TraceIdMiddleware)
    return TestClient(app)


@pytest.fixture
def get_report(mounted_app: MountedApp) -> GetReport:
    """Request a report with independently declared route and interface roles."""

    def get(
        identity: Identity | None,
        *,
        route_roles: tuple[str, ...] = (),
        interface_roles: tuple[str, ...] = (),
    ) -> ClientResponse:
        class ReportInterface(RestInterface[str]):
            prefix = "/reports"
            requires_roles = interface_roles
            routes = (
                make(
                    RestRoute,
                    use_case=ReportUseCase,
                    method="GET",
                    path="/",
                    requires_roles=route_roles,
                ),
            )

        BUILDS.clear()
        app = mounted_app(ReportInterface, identity=identity)
        return TestClient(app, raise_server_exceptions=False).get("/reports/")

    return get
