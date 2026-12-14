"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

import sys
import types
from collections.abc import Callable, Collection, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from importlib.metadata import entry_points
from pathlib import Path
from threading import Barrier
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Unpack

import pytest
import yaml
from fastapi.testclient import TestClient
from httpx2 import Response as ClientResponse

from loom.composition import Application, Project
from loom.composition._sql import SqlWiring
from loom.core.checks import DEPLOY_CHECKS_GROUP, CheckRun, CheckScope, CheckSet, DeployReport
from loom.core.command import Command
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.environment import Environment
from loom.core.identity import Identity
from loom.core.model import BaseModel, ColumnField
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.repository.capabilities import (
    Creatable,
    Deletable,
    Listable,
    Readable,
    Updatable,
)
from loom.core.stores.repository.registry import repository_for
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest.autocrud import GeneratedCrud
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.config import RestInterfaceConfig, RestRouteConfig
from loom.rest.discovery import RestRoutes
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.compiled_routes import (
    CompileColumns,
    MountedApp,
)
from tests.helpers.composition import (
    NO_DOCS,
    composition_project,
    store_context,
    write_project,
)
from tests.helpers.deploy_checks import CheckCalls
from tests.helpers.installed import LoadedEntryPoint
from tests.unit.rest import served_apis
from tests.unit.rest.doubles import (
    BUILDS,
    Book,
    CheckDeclared,
    CompileBooks,
    CompileRoute,
    ComposeRest,
    CreateUserUseCase,
    GetReport,
    GetUserUseCase,
    InstallCapabilityDiscovery,
    ListUsersUseCase,
    PrepareRoute,
    ReadScannedRoutes,
    ReportUseCase,
    RestInterfaceFactory,
    RestInterfaceOptions,
    RestrictedRecord,
    ServedProject,
    ThirdPartyRestChecks,
    TicketConfig,
)
from tests.unit.rest.served_apis import SERVED_REST

if TYPE_CHECKING:
    from tests.unit.rest.test_fastapi_auto_persistence import _RecordingBackend


@pytest.fixture
def ping_route_config() -> RestRouteConfig:
    """Declare the GET route used by the REST config tests."""
    from tests.unit.rest.test_rest_config import PingUseCase

    reference = f"{PingUseCase.__module__}:{PingUseCase.__name__}"
    return make(RestRouteConfig, use_case=reference, method="GET", path="/")


@pytest.fixture
def ticket_config() -> TicketConfig:
    """Declare the auto-CRUD ``tickets`` entry the REST config tests build."""
    from tests.unit.rest.test_rest_config import Ticket

    def declare(**overrides: Any) -> RestInterfaceConfig:
        options: dict[str, Any] = {
            "prefix": "/tickets",
            "auto": True,
            "model": f"{Ticket.__module__}:{Ticket.__name__}",
            **overrides,
        }
        return make(RestInterfaceConfig, **options)

    return declare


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


_CAPABILITY_SCAN = "rest_capability_scan"


@pytest.fixture
def discover(monkeypatch: pytest.MonkeyPatch) -> InstallCapabilityDiscovery:
    """Provide the REST tests with an explicit discovery result."""

    def install(*interfaces: type, models: tuple[type[BaseModel], ...]) -> None:
        module = types.ModuleType(interfaces[0].__module__)
        module.__dict__.update({cls.__name__: cls for cls in (*interfaces, *models)})
        monkeypatch.setitem(sys.modules, _CAPABILITY_SCAN, module)

    return install


@pytest.fixture
def scanned_routes(discover: InstallCapabilityDiscovery) -> ReadScannedRoutes:
    """Read the REST declarations of an application whose scan finds the given classes."""

    def read(*classes: type) -> RestRoutes:
        discover(*classes, models=())
        config = store_context(app={"name": "demo", "packages": [_CAPABILITY_SCAN]})
        return RestRoutes(composition_project(config))

    return read


@pytest.fixture
def capability_scan_config(tmp_path: Path) -> str:
    """Select the capability test module in a second application config file."""
    path = tmp_path / "capability-scan.yaml"
    path.write_text(f"app:\n  packages: [{_CAPABILITY_SCAN}]\n", encoding="utf-8")
    return str(path)


@pytest.fixture
def compose_rest() -> ComposeRest:
    """Compose the capability test app with the selected default store."""

    def compose(
        store: Mapping[str, object], *, runtime: FastAPIRuntime | None = None
    ) -> Application:
        config = store_context(store, app={"name": "demo", "packages": [_CAPABILITY_SCAN]})
        return composition_project(config).compose(runtime or FastAPIRuntime())

    return compose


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


@pytest.fixture
def config_dir(tmp_path: Path) -> Path:
    """The fixture project as ``base.yaml`` plus a development overlay renaming its API."""
    base = Path(write_project(tmp_path, rest={**NO_DOCS, "title": "Base API"}))
    base.rename(tmp_path / "base.yaml")
    (tmp_path / "development.yaml").write_text(
        yaml.safe_dump({"app": {"rest": {"title": "Local API"}}}), encoding="utf-8"
    )
    return tmp_path


@pytest.fixture
def sql_wiring() -> SqlWiring:
    """Wire one fake analytics connection without a driver registry."""
    from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config

    config = make_sql_config(analytics=make_connection_config())
    return replace(
        SqlWiring.from_config(None),
        config=config,
        service=FakeSqlExecutor().query_service(config),
    )


@pytest.fixture
def check_declared(installed: InstalledEntryPoints) -> CheckDeclared:
    """Run ``loom check``'s deploy checks on an application whose scan finds the given classes."""

    def run(
        *classes: type,
        rest: Mapping[str, Any] = NO_DOCS,
        excluded: Collection[str] = (),
        **sections: Any,
    ) -> DeployReport:
        config = ConfigContext.from_dict({"app": {"name": "acme", "rest": dict(rest)}, **sections})
        components = AppComponents.from_classes(classes)
        checks = make(CheckRun, config=config, installed=installed, scan=lambda: components)
        return checks.run(CheckScope.declared_by(config, excluded=excluded))

    return run


@pytest.fixture
def rest_route_reads(monkeypatch: pytest.MonkeyPatch) -> list[RestRoutes]:
    """Every ``RestRoutes`` read during the test, in order."""
    built: list[RestRoutes] = []
    construct = RestRoutes.__init__

    def counted(self: RestRoutes, source: Any) -> None:
        built.append(self)
        construct(self, source)

    monkeypatch.setattr(RestRoutes, "__init__", counted)
    return built


@pytest.fixture
def third_party_rest_checks() -> ThirdPartyRestChecks:
    """The installed entry points plus a set on ``app.rest`` whose preparer records its runs."""
    calls = CheckCalls()
    checks = CheckSet(prepare=calls.preparer("third-party"))
    installed = entry_points()
    entries = (entry for group in installed.groups for entry in installed.select(group=group))
    extra = LoadedEntryPoint("app.rest", DEPLOY_CHECKS_GROUP, checks)
    return ThirdPartyRestChecks(InstalledEntryPoints([*entries, extra]), calls.calls)


@pytest.fixture
def served_project() -> ServedProject:
    """The project of the ``served_apis`` application, its ``app`` and ``app.rest`` overridden."""

    def build(
        *,
        app: Mapping[str, Any] = MappingProxyType({}),
        rest: Mapping[str, Any] = MappingProxyType({}),
        environment: Environment = Environment.TEST,
        installed: InstalledEntryPoints | None = None,
        **sections: Any,
    ) -> Project:
        written = {
            "name": "acme",
            "packages": [served_apis.__name__],
            "rest": {**SERVED_REST, **rest},
            **app,
        }
        config = ConfigContext.from_dict({"app": written, **sections})
        return composition_project(config, environment=environment, installed=installed)

    return build
