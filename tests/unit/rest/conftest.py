"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

import types
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Unpack, cast

import pytest
from fastapi import FastAPI, Request, Response
from fastapi.testclient import TestClient
from httpx2 import Response as ClientResponse
from starlette.middleware.base import RequestResponseEndpoint

from loom.composition import Project
from loom.core.di.container import LoomContainer
from loom.core.discovery.base import AppComponents
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.environment import Environment
from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.model import BaseModel
from loom.core.observability.observability import Observability
from loom.core.stores import StorePlugin
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from loom.rest.auth import Authenticator
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.fastapi.app import CompiledApi
from loom.rest.fastapi.auto import create_app
from loom.rest.fastapi.router import FastAPIRouter
from loom.rest.model import RestInterface, RestRoute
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
    ListingProject,
    ListingProjectFactory,
    ListUsersUseCase,
    MountedApp,
    PrepareRoute,
    ReportUseCase,
    RestInterfaceFactory,
    RestInterfaceOptions,
)

if TYPE_CHECKING:
    from tests.unit.rest.test_fastapi_auto_persistence import _RecordingBackend


__all__ = ["application_openings", "fixture_project", "served_error"]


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
def compile_columns() -> CompileColumns:
    def compile_them(*interfaces: type[RestInterface[Any]]) -> list[CompiledRoute]:
        compiler = UseCaseCompiler()
        for interface in interfaces:
            for route in interface.routes:
                compiler.compile(route.use_case)
        rest = RestInterfaceCompiler(compiler)
        return [route for interface in interfaces for route in rest.compile(interface)]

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
def listing_project(rest_interface: RestInterfaceFactory) -> ListingProjectFactory:
    def build(model: type[BaseModel], backend: object) -> Project:
        interface = rest_interface(name="RecordListing", model=model, auto=True, include=("list",))
        return make(
            ListingProject,
            config=store_context(),
            environment=Environment.TEST,
            observability=Observability.noop(),
            components=make(AppComponents, models=(model,), use_cases=(), classes=(interface,)),
            backend=cast(StorePlugin, backend),
        )

    return build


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
