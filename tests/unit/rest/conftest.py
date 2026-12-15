"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

import types
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from typing import Any

import pytest
import yaml

from loom.composition._sql import SqlWiring
from loom.core.command import Command
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository.capabilities import (
    Creatable,
    Deletable,
    Listable,
    Readable,
    Updatable,
)
from loom.core.stores.repository.registry import repository_for
from loom.http.fastapi.app import create_app
from loom.rest.autocrud import GeneratedCrud
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.config import RestRouteConfig
from loom.rest.model import RestInterface
from loom.testing import make
from tests.helpers.compiled_routes import (
    CompileColumns,
    MountedApp,
)
from tests.helpers.composition import NO_DOCS, write_project
from tests.helpers.deploy_checks import DeployReportFactory
from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config
from tests.unit.rest.doubles import (
    CAPABILITY_SCAN,
    CompileBooks,
    CompileRoute,
    ComposeRest,
    CreateUserUseCase,
    DiscoveryProject,
    GetReport,
    GetUserUseCase,
    InstallCapabilityDiscovery,
    ListUsersUseCase,
    PingUseCase,
    PrepareRoute,
    ReadScannedRoutes,
    RecordingBackend,
    RestCheckIds,
    RestInterfaceFactory,
    RestrictedRecord,
    ServedProject,
    TicketConfig,
)


@pytest.fixture
def rest_check_ids(deploy_report: DeployReportFactory) -> RestCheckIds:
    """Provide REST deploy-check IDs for the supplied configuration sections."""
    return RestCheckIds(deploy_report)


@pytest.fixture
def ping_route_config() -> RestRouteConfig:
    """Declare the GET route used by the REST config tests."""
    reference = f"{PingUseCase.__module__}:{PingUseCase.__name__}"
    return make(RestRouteConfig, use_case=reference, method="GET", path="/")


@pytest.fixture
def ticket_config() -> TicketConfig:
    """Declare the auto-CRUD ``tickets`` entry the REST config tests build."""
    return TicketConfig()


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
    return RestInterfaceFactory()


@pytest.fixture
def compile_books(
    rest_interface: RestInterfaceFactory, compile_columns: CompileColumns
) -> CompileBooks:
    return CompileBooks(rest_interface, compile_columns)


@pytest.fixture
def prepare_route(rest_interface: RestInterfaceFactory) -> PrepareRoute:
    return PrepareRoute(rest_interface)


@pytest.fixture
def compile_route(
    rest_interface: RestInterfaceFactory, compile_columns: CompileColumns
) -> CompileRoute:
    """Build and compile one route with stable method and path defaults."""
    return CompileRoute(rest_interface, compile_columns)


@pytest.fixture
def discover(monkeypatch: pytest.MonkeyPatch) -> InstallCapabilityDiscovery:
    """Provide the REST tests with an explicit discovery result."""
    return InstallCapabilityDiscovery(monkeypatch)


@pytest.fixture
def scanned_routes(discover: InstallCapabilityDiscovery) -> ReadScannedRoutes:
    """Read the REST declarations of an application whose scan finds the given classes."""
    return ReadScannedRoutes(discover)


@pytest.fixture
def capability_scan_config(tmp_path: Path) -> str:
    """Select the capability test module in a second application config file."""
    path = tmp_path / "capability-scan.yaml"
    path.write_text(f"app:\n  packages: [{CAPABILITY_SCAN}]\n", encoding="utf-8")
    return str(path)


@pytest.fixture
def compose_rest() -> ComposeRest:
    """Compose the capability test app with the selected default store."""
    return ComposeRest()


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
def discovery_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DiscoveryProject:
    """Compose with a scanned interface whose model is defined outside its package."""
    monkeypatch.syspath_prepend(str(tmp_path))
    return DiscoveryProject(tmp_path)


@pytest.fixture
def recording_store(tmp_path: Path) -> type[RecordingBackend]:
    metadata = tmp_path / "recording-1.0.dist-info"
    metadata.mkdir()
    (metadata / "entry_points.txt").write_text(
        "[loom.stores.plugins]\n"
        f"recording = {RecordingBackend.__module__}:{RecordingBackend.__name__}\n",
        encoding="utf-8",
    )
    RecordingBackend.events.clear()
    RecordingBackend.contexts.clear()
    path = write_project(tmp_path, store={"backend": "recording"})
    assert create_app(path, environment="test") is not None
    return RecordingBackend


@pytest.fixture
def get_report(mounted_app: MountedApp, rest_interface: RestInterfaceFactory) -> GetReport:
    """Request a report with independently declared route and interface roles."""
    return GetReport(mounted_app, rest_interface)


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
    config = make_sql_config(analytics=make_connection_config())
    return replace(
        SqlWiring.from_config(None),
        config=config,
        service=FakeSqlExecutor().query_service(config),
    )


@pytest.fixture
def served_project() -> ServedProject:
    """The project of the ``served_apis`` application, its ``app`` and ``app.rest`` overridden."""
    return ServedProject()
