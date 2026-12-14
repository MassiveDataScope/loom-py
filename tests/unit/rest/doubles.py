"""Doubles shared by the REST unit tests."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from typing import Any, NamedTuple, Protocol, TypedDict, Unpack

from httpx2 import Response

from loom.composition import Application, Project
from loom.core.checks import DeployReport
from loom.core.environment import Environment
from loom.core.identity import Identity
from loom.core.model import JSON, BaseModel, Cardinality, ColumnField, RelationField
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.config import RestInterfaceConfig
from loom.rest.discovery import RestRoutes
from loom.rest.model import DeclaredFields, PaginationMode, RestInterface, RestRoute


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


class RestInterfaceFactory(Protocol):
    def __call__(
        self,
        *routes: RestRoute,
        prefix: str | None = ...,
        name: str = ...,
        model: type[Any] = ...,
        **attrs: Unpack[RestInterfaceOptions],
    ) -> type[RestInterface[Any]]: ...


class TicketConfig(Protocol):
    """Declare the auto-CRUD ``tickets`` entry over ``Ticket``, with *overrides*."""

    def __call__(self, **overrides: Any) -> RestInterfaceConfig: ...


class PrepareRoute(Protocol):
    def __call__(
        self,
        use_case: type[UseCase[Any, Any]],
        *,
        status_code: int = ...,
    ) -> tuple[RestInterfaceCompiler, type[RestInterface[Any]]]: ...


class CompileBooks(Protocol):
    def __call__(
        self, *routes: RestRoute, **attrs: Unpack[RestInterfaceOptions]
    ) -> list[CompiledRoute]: ...


BUILDS: list[str] = []


class ReportUseCase(UseCase[Any, dict[str, str]]):
    """Records its own construction so denials can be proven to skip it."""

    def __init__(self) -> None:
        BUILDS.append(type(self).__name__)

    async def execute(self) -> dict[str, str]:
        return {"status": "ok"}


class GetReport(Protocol):
    def __call__(
        self,
        identity: Identity | None,
        *,
        route_roles: tuple[str, ...] = (),
        interface_roles: tuple[str, ...] = (),
    ) -> Response: ...


class CompositeKeyed(BaseModel):
    __tablename__ = "test_composite_model_autocrud"

    account_id: int = ColumnField(primary_key=True)
    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=100)


class CompileRoute(Protocol):
    """Compile a one-route REST interface for a use case."""

    def __call__(
        self, use_case: type[UseCase[Any, Any]], *, sortable: tuple[str, ...] | None = ...
    ) -> CompiledRoute: ...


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


class ListUsersUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class UncompiledUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class InstallCapabilityDiscovery(Protocol):
    """Make *interfaces* and *models* what the capability scan discovers."""

    def __call__(self, *interfaces: type, models: tuple[type[BaseModel], ...]) -> None: ...


class ReadScannedRoutes(Protocol):
    """Read the REST declarations of an application whose scan finds *classes*."""

    def __call__(self, *classes: type) -> RestRoutes: ...


class ComposeRest(Protocol):
    """Compose the capability scan app over *store*."""

    def __call__(
        self, store: Mapping[str, object], *, runtime: FastAPIRuntime | None = None
    ) -> Application: ...


RestrictedRecord = Callable[[str], tuple[type[BaseModel], type[RestInterface[Any]]]]
"""A model and its interface restricted to one capability."""


class CheckDeclared(Protocol):
    """Run ``loom check``'s deploy checks on an application whose scan finds *classes*."""

    def __call__(
        self,
        *classes: type,
        rest: Mapping[str, Any] = ...,
        excluded: Collection[str] = ...,
        **sections: Any,
    ) -> DeployReport: ...


class ThirdPartyRestChecks(NamedTuple):
    """The installed entry points plus a third-party set on ``app.rest`` that records preparing."""

    installed: InstalledEntryPoints
    calls: list[str]


class ServedProject(Protocol):
    """The project of the ``served_apis`` application, its ``app`` and ``app.rest`` overridden."""

    def __call__(
        self,
        *,
        app: Mapping[str, Any] = ...,
        rest: Mapping[str, Any] = ...,
        environment: Environment = ...,
        installed: InstalledEntryPoints | None = ...,
        **sections: Any,
    ) -> Project: ...
