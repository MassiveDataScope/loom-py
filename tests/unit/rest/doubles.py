"""Doubles shared by the REST unit tests."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol, TypedDict, Unpack

from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx2 import Response
from typing_extensions import override

from loom.composition import Project
from loom.core.discovery.base import AppComponents
from loom.core.identity import Identity
from loom.core.model import JSON, BaseModel, Cardinality, ColumnField, RelationField
from loom.core.observability.event import LifecycleEvent
from loom.core.stores import StorePlugin
from loom.core.stores.catalog import StoreKey
from loom.core.use_case.use_case import UseCase
from loom.rest.auth import Authenticator, RequestCredentials
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.model import DeclaredFields, PaginationMode, RestInterface, RestRoute


class CorsClient(Protocol):
    def __call__(
        self, cors: dict[str, Any] | None = None, authenticator: Authenticator | None = None
    ) -> TestClient: ...


class ItemsClient(Protocol):
    def __call__(self, *, max_limit: int = ...) -> TestClient: ...


class RefusingAuthenticator:
    """Authenticator that never accepts anyone, to prove preflights bypass it."""

    name = "never"
    provides_roles = False

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        del credentials
        return None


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


class MountedApp(Protocol):
    def __call__(
        self, interface: type[RestInterface[Any]], *, identity: Identity | None = None
    ) -> FastAPI: ...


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


class CompileColumns(Protocol):
    def __call__(self, *interfaces: type[RestInterface[Any]]) -> list[CompiledRoute]: ...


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


class RecordingLifecycleObserver:
    """Captures every lifecycle event emitted through the observability runtime."""

    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)


def route_paths(app: FastAPI) -> set[str]:
    """Read the path strings from a FastAPI app’s route table."""
    return {str(getattr(route, "path", "")) for route in app.routes}


@dataclass(frozen=True, kw_only=True)
class ListingProject(Project):
    """Supply discovered components and a store plugin for the CRUD gate."""

    components: AppComponents
    backend: StorePlugin

    @property
    @override
    def discovered(self) -> AppComponents:
        return self.components

    @override
    def resolve_store_plugin(self, key: StoreKey, *, default: str) -> StorePlugin:
        return self.backend


ListingProjectFactory = Callable[[type[BaseModel], object], Project]
