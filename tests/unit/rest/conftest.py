"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

import types
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Unpack, cast

import pytest
from typing_extensions import override

from loom.composition import Project
from loom.core.discovery.base import AppComponents
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.environment import Environment
from loom.core.model import BaseModel
from loom.core.observability.observability import Observability
from loom.core.stores import StorePlugin
from loom.core.stores.catalog import StoreKey
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.composition import application_openings, fixture_project
from tests.helpers.served_error import ServedError
from tests.unit.rest._composition import store_context
from tests.unit.rest.doubles import (
    Book,
    CompileBooks,
    CompileColumns,
    CompileRoute,
    CreateUserUseCase,
    GetUserUseCase,
    ListUsersUseCase,
    PrepareRoute,
    RestInterfaceFactory,
    RestInterfaceOptions,
)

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


@dataclass(frozen=True, kw_only=True)
class ListingProject(Project):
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
