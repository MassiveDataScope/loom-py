"""Doubles shared by the REST unit tests."""

from __future__ import annotations

import sys
import types
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from operator import methodcaller
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar, TypedDict, Unpack

import pytest
from fastapi.testclient import TestClient
from httpx2 import Response

from loom.composition import Application, Project
from loom.core.checks import Scan
from loom.core.config import ConfigContext
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.identity import Identity
from loom.core.model import JSON, BaseModel, Cardinality, ColumnField, RelationField
from loom.core.stores import NullStorePlugin, StoreWiring
from loom.core.stores.catalog import MODELS_ONLY, StoreCapabilities, StoreSpec
from loom.core.stores.profile import StorePluginContext
from loom.core.stores.repository import PaginationMode
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest._compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest._config import RestInterfaceConfig
from loom.rest._discovery import RestRoutes
from loom.rest.model import DeclaredFields, RestInterface, RestRoute
from loom.testing import make
from tests.helpers.compiled_routes import CompileColumns, MountedApp
from tests.helpers.composition import composition_project, store_context
from tests.helpers.deploy_checks import EMPTY_SCAN, DeployReportFactory
from tests.unit.rest import served_apis
from tests.unit.rest.served_apis import SERVED_REST

CAPABILITY_SCAN = "rest_capability_scan"


class PaginationOptions(TypedDict, total=False):
    pagination_mode: PaginationMode
    allow_pagination_override: bool


class RestInterfaceOptions(PaginationOptions, total=False):
    allowed_profiles: tuple[str, ...]
    auto: bool
    expose_profile: bool
    filterable: DeclaredFields
    include: tuple[str, ...]
    profile_default: str
    public: tuple[str, ...]
    requires_roles: tuple[str, ...]
    sortable: DeclaredFields


@dataclass(frozen=True, slots=True)
class RestInterfaceFactory:
    """Declare a REST interface over a model and routes."""

    def __call__(
        self,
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
            exec_body=methodcaller("update", namespace),
        )


class Ticket(BaseModel):
    __tablename__ = "rest_config_unit_tickets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    title: str = ColumnField(length=80)


class PingUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "pong"


@dataclass(frozen=True, slots=True)
class TicketConfig:
    """Declare the auto-CRUD ``tickets`` entry over ``Ticket``, with *overrides*."""

    def __call__(self, **overrides: Any) -> RestInterfaceConfig:
        options: dict[str, Any] = {
            "prefix": "/tickets",
            "auto": True,
            "model": f"{Ticket.__module__}:{Ticket.__name__}",
            **overrides,
        }
        return make(RestInterfaceConfig, **options)


@dataclass(frozen=True, slots=True)
class PrepareRoute:
    """Prepare a route and its compiler for one use case."""

    rest_interface: RestInterfaceFactory

    def __call__(
        self, use_case: type[UseCase[Any, Any]], *, status_code: int = 200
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
        return RestInterfaceCompiler(compiler), self.rest_interface(
            route, prefix="/items", model=Any
        )


@dataclass(frozen=True, slots=True)
class CompileBooks:
    """Compile routes declared on the books interface."""

    rest_interface: RestInterfaceFactory
    compile_columns: CompileColumns

    def __call__(
        self, *routes: RestRoute, **attrs: Unpack[RestInterfaceOptions]
    ) -> list[CompiledRoute]:
        return self.compile_columns(
            self.rest_interface(*routes, prefix="/books", model=Book, **attrs)
        )


BUILDS: list[str] = []


class ReportUseCase(UseCase[Any, dict[str, str]]):
    """Records its own construction so denials can be proven to skip it."""

    def __init__(self) -> None:
        BUILDS.append(type(self).__name__)

    async def execute(self) -> dict[str, str]:
        return {"status": "ok"}


@dataclass(frozen=True, slots=True)
class GetReport:
    """Request a report with independently declared route and interface roles."""

    mounted_app: MountedApp
    rest_interface: RestInterfaceFactory

    def __call__(
        self,
        identity: Identity | None,
        *,
        route_roles: tuple[str, ...] = (),
        interface_roles: tuple[str, ...] = (),
    ) -> Response:
        route = make(
            RestRoute,
            use_case=ReportUseCase,
            method="GET",
            path="/",
            requires_roles=route_roles,
        )
        interface = self.rest_interface(
            route, prefix="/reports", name="ReportInterface", requires_roles=interface_roles
        )
        BUILDS.clear()
        app = self.mounted_app(interface, identity=identity)
        return TestClient(app, raise_server_exceptions=False).get("/reports/")


class CompositeKeyed(BaseModel):
    __tablename__ = "test_composite_model_autocrud"

    account_id: int = ColumnField(primary_key=True)
    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=100)


@dataclass(frozen=True, slots=True)
class CompileRoute:
    """Compile a one-route REST interface for a use case."""

    rest_interface: RestInterfaceFactory
    compile_columns: CompileColumns

    def __call__(
        self, use_case: type[UseCase[Any, Any]], *, sortable: tuple[str, ...] | None = None
    ) -> CompiledRoute:
        route = make(RestRoute, use_case=use_case, method="GET", path="/", sortable=sortable)
        (compiled,) = self.compile_columns(
            self.rest_interface(route, prefix="/parcels", name="Parcels", model=Any)
        )
        return compiled


class Shelf(BaseModel):
    __tablename__ = "rest_compiler_shelves"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField(length=32)


class Book(BaseModel):
    __tablename__ = "rest_compiler_books"

    id: int = ColumnField(primary_key=True)
    title: str = ColumnField(length=64)
    pages: int = ColumnField()
    notes: dict[str, Any] = ColumnField(JSON)
    shelf_id: int = ColumnField(foreign_key="rest_compiler_shelves.id")
    shelf: Shelf | None = RelationField(foreign_key="shelf_id", cardinality=Cardinality.MANY_TO_ONE)


class CreateUserUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class GetUserUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


GET_USER = make(RestRoute, use_case=GetUserUseCase, method="GET", path="")
"""A route reading a user at the interface's prefix."""


class ListUsersUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class UncompiledUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


@dataclass(frozen=True, slots=True)
class InstallCapabilityDiscovery:
    """Make *interfaces* and *models* what the capability scan discovers."""

    monkeypatch: pytest.MonkeyPatch

    def __call__(self, *interfaces: type, models: tuple[type[BaseModel], ...]) -> None:
        module = types.ModuleType(interfaces[0].__module__)
        module.__dict__.update({cls.__name__: cls for cls in (*interfaces, *models)})
        self.monkeypatch.setitem(sys.modules, CAPABILITY_SCAN, module)


@dataclass(frozen=True, slots=True)
class ReadScannedRoutes:
    """Read the REST declarations of an application whose scan finds *classes*."""

    discover: InstallCapabilityDiscovery

    def __call__(self, *classes: type) -> RestRoutes:
        self.discover(*classes, models=())
        config = store_context(app={"name": "demo", "packages": [CAPABILITY_SCAN]})
        return RestRoutes(composition_project(config))


@dataclass(frozen=True, slots=True)
class ComposeRest:
    """Compose the capability scan app over *store*."""

    def __call__(
        self, store: Mapping[str, object], *, runtime: FastAPIRuntime | None = None
    ) -> Application:
        config = store_context(store, app={"name": "demo", "packages": [CAPABILITY_SCAN]})
        return composition_project(config).compose(runtime or FastAPIRuntime())


RestrictedRecord = Callable[[str], tuple[type[BaseModel], type[RestInterface[Any]]]]
"""A model and its interface restricted to one capability."""


@dataclass(frozen=True, slots=True)
class ServedProject:
    """The project of the ``served_apis`` application, its ``app`` and ``app.rest`` overridden."""

    def __call__(
        self,
        *,
        app: Mapping[str, Any] = MappingProxyType({}),
        rest: Mapping[str, Any] = MappingProxyType({}),
        **sections: Any,
    ) -> Project:
        written = {
            "name": "acme",
            "packages": [served_apis.__name__],
            "rest": {**SERVED_REST, **rest},
            **app,
        }
        config = ConfigContext.from_dict({"app": written, **sections})
        return composition_project(config)


@dataclass(frozen=True, slots=True)
class DiscoveryProject:
    """Compose with a scanned interface whose model is defined outside its package."""

    root: Path

    def __call__(self, store: Mapping[str, object] | None, interface: str) -> Project:
        package = f"rest_discovery_{self.root.name}"
        (self.root / f"{package}.py").write_text(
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
        return composition_project(ctx, code_path=self.root)


class RestCheckIds:
    """Read the REST deploy-check IDs for an application configuration."""

    def __init__(self, deploy_report: DeployReportFactory) -> None:
        self._deploy_report = deploy_report

    def __call__(
        self, app: dict[str, Any], *, scan: Scan = EMPTY_SCAN, **sections: Any
    ) -> list[str]:
        config = ConfigContext.from_dict({"app": app, **sections})
        report = self._deploy_report(config, scan=scan)
        return [result.id for result in report.results if result.id.startswith("loom.rest.")]


class RecordingBackend:
    """Record the build inputs and model preparation of a third-party backend."""

    name: ClassVar[str] = "recording"
    repository_type: ClassVar[type[Any] | None] = None
    events: ClassVar[list[tuple[str, tuple[type[BaseModel], ...]]]] = []
    contexts: ClassVar[list[StorePluginContext]] = []

    def capabilities(self, spec: StoreSpec) -> StoreCapabilities:
        del spec
        return MODELS_ONLY

    def build(
        self, ctx: ConfigContext, models: Sequence[type[BaseModel]], context: StorePluginContext
    ) -> StoreWiring:
        self.events.append(("build", tuple(models)))
        self.contexts.append(context)
        return replace(
            NullStorePlugin().build(ctx, models, context), prepare_models=self._prepare_models
        )

    def _prepare_models(self, models: Sequence[type[BaseModel]]) -> None:
        self.events.append(("prepare_models", tuple(models)))
