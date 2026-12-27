"""Unit tests for RestInterfaceCompiler."""

from __future__ import annotations

import dataclasses
import logging
import re
from typing import Any
from uuid import UUID

import msgspec
import pydantic
import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.errors import CompilationError
from loom.core.log_names import LogField
from loom.core.model import JSON, BaseModel, ColumnField, String
from loom.core.stores.repository import PaginationMode
from loom.core.stores.repository.query import CursorResult, PageResult, QuerySpec
from loom.core.use_case import Created, Query
from loom.core.use_case.field_ref import F
from loom.core.use_case.use_case import UseCase
from loom.rest._compiler import RestInterfaceCompiler
from loom.rest._selection import InterfaceCompilationError, RouteSources
from loom.rest.event import RestEvent
from loom.rest.model import ALL, RestApiDefaults, RestInterface, RestRoute
from loom.testing import make
from tests.helpers.compiled_routes import CompileColumns, SelectRoutes
from tests.helpers.encrypted_models import AcmeSealedAccount
from tests.unit.rest.doubles import (
    Book,
    CompileBooks,
    CreateUserUseCase,
    GetUserUseCase,
    ListUsersUseCase,
    PaginationOptions,
    PrepareRoute,
    RestInterfaceFactory,
    Shelf,
    UncompiledUseCase,
)

_POST = make(RestRoute, use_case=CreateUserUseCase, method="POST", path="/")
_GET = make(RestRoute, use_case=GetUserUseCase, method="GET", path="/{user_id}")
_GET_ID = make(RestRoute, use_case=GetUserUseCase, method="GET", path="/{id}")
_LIST = make(RestRoute, use_case=ListUsersUseCase, method="GET", path="/")
_UNCOMPILED_POST = make(RestRoute, use_case=UncompiledUseCase, method="POST", path="/")
_CURSOR: PaginationOptions = {"pagination_mode": PaginationMode.CURSOR}
_OFFSET: PaginationOptions = {"pagination_mode": PaginationMode.OFFSET}
_LOCKED: PaginationOptions = {"allow_pagination_override": False}
_OPEN: PaginationOptions = {"allow_pagination_override": True}
_PROFILE_EXPOSURE_ERROR = (
    r"\AIFace: route \(GET, '/\{id\}'\) has profile exposure enabled but no allowed profiles\. "
    r"Declare at least one allowed profile\.\Z"
)


class TestCompile:
    def test_compile_single_route(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(select_routes(rest_interface(_POST)))
        assert len(result) == 1
        assert result[0].route.use_case is CreateUserUseCase

    def test_compile_multiple_routes(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(select_routes(rest_interface(_POST, _GET, _LIST)))
        assert len(result) == 3

    def test_compile_full_path_assembled(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(select_routes(rest_interface(_GET)))
        assert result[0].full_path == "/users/{user_id}"

    def test_compile_prefix_trailing_slash_stripped(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(
            select_routes(rest_interface(_POST, prefix="/users/"))
        )
        assert result[0].full_path == "/users/"


class TestPaginationPolicy:
    @pytest.mark.parametrize(
        ("on_route", "on_interface", "global_mode"),
        [
            (_CURSOR, _OFFSET, PaginationMode.OFFSET),
            ({}, _CURSOR, PaginationMode.OFFSET),
            ({}, {}, PaginationMode.CURSOR),
        ],
        ids=["route", "interface", "global"],
    )
    def test_pagination_mode(
        self,
        select_routes: SelectRoutes,
        use_case_compiler: UseCaseCompiler,
        rest_interface: RestInterfaceFactory,
        on_route: PaginationOptions,
        on_interface: PaginationOptions,
        global_mode: PaginationMode,
    ) -> None:
        route = dataclasses.replace(_LIST, **on_route)
        iface = rest_interface(route, prefix="/items", **on_interface)
        defaults = make(RestApiDefaults, pagination_mode=global_mode)
        (compiled,) = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile_selection(
            select_routes(iface)
        )
        assert compiled.effective_pagination_mode == PaginationMode.CURSOR

    @pytest.mark.parametrize(
        ("on_route", "on_interface", "global_override", "expected"),
        [
            (_LOCKED, _OPEN, True, False),
            (_OPEN, _LOCKED, False, True),
            ({}, _LOCKED, True, False),
            ({}, _OPEN, False, True),
            ({}, {}, False, False),
        ],
        ids=["route-locks", "route-opens", "interface-locks", "interface-opens", "global"],
    )
    def test_pagination_override(
        self,
        select_routes: SelectRoutes,
        use_case_compiler: UseCaseCompiler,
        rest_interface: RestInterfaceFactory,
        on_route: PaginationOptions,
        on_interface: PaginationOptions,
        global_override: bool,
        expected: bool,
    ) -> None:
        route = dataclasses.replace(_LIST, **on_route)
        iface = rest_interface(route, prefix="/items", **on_interface)
        defaults = make(RestApiDefaults, allow_pagination_override=global_override)
        (compiled,) = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile_selection(
            select_routes(iface)
        )
        assert compiled.effective_allow_pagination_override is expected


class TestProfilePolicy:
    @pytest.mark.parametrize(
        ("on_route", "on_interface", "expected"),
        [
            (
                (("detail",), ("editor",)),
                (("summary",), ("reader",), True),
                (("detail",), ("editor",), True),
            ),
            (((), ()), (("summary",), ("reader",), True), (("summary",), ("reader",), True)),
            (((), ()), ((), (), False), (("compact",), (), False)),
        ],
        ids=["route", "interface", "defaults"],
    )
    def test_collection_and_exposure_precedence(
        self,
        select_routes: SelectRoutes,
        use_case_compiler: UseCaseCompiler,
        rest_interface: RestInterfaceFactory,
        on_route: tuple[tuple[str, ...], tuple[str, ...]],
        on_interface: tuple[tuple[str, ...], tuple[str, ...], bool],
        expected: tuple[tuple[str, ...], tuple[str, ...], bool],
    ) -> None:
        profiles, roles, exposed = on_interface
        iface = rest_interface(
            dataclasses.replace(_GET_ID, allowed_profiles=on_route[0], requires_roles=on_route[1]),
            prefix="/items",
            allowed_profiles=profiles,
            requires_roles=roles,
            expose_profile=exposed,
        )
        defaults = make(RestApiDefaults, allowed_profiles=("compact",))
        (route,) = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile_selection(
            select_routes(iface)
        )

        assert (
            route.effective_allowed_profiles,
            route.effective_requires_roles,
            route.effective_expose_profile,
        ) == expected

    def test_profile_default_route_level(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        iface = rest_interface(
            dataclasses.replace(_GET_ID, profile_default="detail"),
            prefix="/items",
            profile_default="summary",
        )
        result = rest_compiler.compile_selection(select_routes(iface))
        assert result[0].effective_profile_default == "detail"

    def test_profile_default_interface_level(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        iface = rest_interface(_GET_ID, prefix="/items", profile_default="summary")
        result = rest_compiler.compile_selection(select_routes(iface))
        assert result[0].effective_profile_default == "summary"

    def test_profile_default_global(
        self,
        select_routes: SelectRoutes,
        use_case_compiler: UseCaseCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        iface = rest_interface(_GET_ID, prefix="/items")
        result = RestInterfaceCompiler(
            use_case_compiler, defaults=make(RestApiDefaults, profile_default="compact")
        ).compile_selection(select_routes(iface))
        assert result[0].effective_profile_default == "compact"

    def test_allowed_profiles_route_level(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        iface = rest_interface(
            dataclasses.replace(_GET_ID, allowed_profiles=("detail", "full")),
            prefix="/items",
            allowed_profiles=("summary",),
        )
        result = rest_compiler.compile_selection(select_routes(iface))
        assert result[0].effective_allowed_profiles == ("detail", "full")


class TestErrors:
    def test_selecting_missing_prefix_raises(
        self,
        select_routes: SelectRoutes,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        interface = rest_interface(_POST, prefix="")
        with pytest.raises(InterfaceCompilationError, match="prefix"):
            select_routes(interface)

    def test_selecting_prefix_placeholder_raises(self, select_routes: SelectRoutes) -> None:
        class IFace(RestInterface[str]):
            prefix = "/customers/{customer_id}/tickets"
            routes = (_GET,)

        with pytest.raises(InterfaceCompilationError) as excinfo:
            select_routes(IFace)
        message = str(excinfo.value)
        assert "IFace" in message
        assert "'/customers/{customer_id}/tickets'" in message
        assert "path" in message

    def test_selecting_empty_routes_raises(self, select_routes: SelectRoutes) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = ()

        with pytest.raises(InterfaceCompilationError, match="routes"):
            select_routes(IFace)

    def test_compile_uncompiled_use_case_raises(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        selection = select_routes(rest_interface(_UNCOMPILED_POST))
        with pytest.raises(InterfaceCompilationError, match="the kernel did not compile"):
            rest_compiler.compile_selection(selection)

    @pytest.mark.parametrize(
        "use_case", [CreateUserUseCase, GetUserUseCase], ids=["same-handler", "other-handler"]
    )
    def test_selecting_duplicate_method_path_raises(
        self,
        select_routes: SelectRoutes,
        rest_interface: RestInterfaceFactory,
        use_case: type[UseCase[Any, Any]],
    ) -> None:
        iface = rest_interface(_POST, dataclasses.replace(_POST, use_case=use_case))
        with pytest.raises(InterfaceCompilationError, match="duplicate"):
            select_routes(iface)

    def test_compile_expose_profile_without_allowed_profiles_raises(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        route = dataclasses.replace(_GET_ID, expose_profile=True, allowed_profiles=())
        selection = select_routes(rest_interface(route))

        with pytest.raises(InterfaceCompilationError, match=_PROFILE_EXPOSURE_ERROR):
            rest_compiler.compile_selection(selection)

    def test_compile_expose_profile_with_allowed_profiles_ok(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        route = dataclasses.replace(_GET_ID, expose_profile=True, allowed_profiles=("detail",))
        result = rest_compiler.compile_selection(select_routes(rest_interface(route)))
        assert result[0].effective_expose_profile is True

    def test_compile_expose_profile_from_interface_with_allowed_profiles_ok(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(
            select_routes(
                rest_interface(_GET_ID, expose_profile=True, allowed_profiles=("detail",))
            )
        )
        assert result[0].effective_expose_profile is True

    def test_compile_expose_profile_from_interface_without_allowed_profiles_raises(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        selection = select_routes(rest_interface(_GET_ID, expose_profile=True, allowed_profiles=()))
        with pytest.raises(InterfaceCompilationError, match=_PROFILE_EXPOSURE_ERROR):
            rest_compiler.compile_selection(selection)


class TestReadOnly:
    def test_get_route_is_read_only(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(select_routes(rest_interface(_GET_ID)))
        assert result[0].read_only is True

    def test_post_route_is_not_read_only(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(select_routes(rest_interface(_POST)))
        assert result[0].read_only is False

    def test_mixed_routes_read_only_per_method(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        result = rest_compiler.compile_selection(
            select_routes(rest_interface(_GET_ID, _POST, _LIST))
        )
        assert [cr.read_only for cr in result] == [True, False, True]

    def test_execution_plan_read_only_from_class_flag(
        self, use_case_compiler: UseCaseCompiler
    ) -> None:
        class _ReadOnlyUC(UseCase[Any, str]):
            read_only = True

            async def execute(self) -> str:
                return "ok"

        plan = use_case_compiler.compile(_ReadOnlyUC)
        assert plan.read_only is True

    def test_execution_plan_read_only_defaults_false(
        self, use_case_compiler: UseCaseCompiler
    ) -> None:
        plan = use_case_compiler.compile(GetUserUseCase)
        assert plan.read_only is False


class TestCompileSelection:
    def test_python_interfaces_compile_before_config_ones(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        sources = RouteSources.from_interfaces(
            python=[rest_interface(_POST)], config=[rest_interface(_GET, prefix="/customers")]
        )

        result = rest_compiler.compile_selection(sources.select_routes())

        assert [r.full_path for r in result] == ["/users/", "/customers/{user_id}"]

    def test_disable_routes_removes_the_named_route(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        sources = RouteSources.from_interfaces(python=[rest_interface(_POST, _GET)])

        result = rest_compiler.compile_selection(
            sources.select_routes(disabled=[("GET", "/users/{user_id}")])
        )

        assert [r.full_path for r in result] == ["/users/"]

    def test_one_compiler_serves_each_selection_of_one_interface(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        sources = RouteSources.from_interfaces(python=[rest_interface(_POST, _GET)])

        first = rest_compiler.compile_selection(
            sources.select_routes(disabled=[("GET", "/users/{user_id}")])
        )
        second = rest_compiler.compile_selection(sources.select_routes())

        assert ([r.key for r in first], [r.key for r in second]) == (
            [("POST", "/users/")],
            [("POST", "/users/"), ("GET", "/users/{user_id}")],
        )


class TestCreatedResult:
    """A ``Created`` result must wrap one of the other members of the result union."""

    class CreatesOrReturns(UseCase[Any, str | Created[str]]):
        async def execute(self) -> str | Created[str]:
            return "ok"

    class WrapsAnotherType(UseCase[Any, Any]):
        async def execute(self) -> str | Created[int]:
            return "ok"

    class CreatedTwice(UseCase[Any, Any]):
        async def execute(self) -> str | int | Created[str] | Created[int]:
            return "ok"

    class OnlyCreated(UseCase[Any, Any]):
        async def execute(self) -> Created[str]:
            raise NotImplementedError

    class BareCreated(UseCase[Any, Any]):
        async def execute(self) -> str | Created:  # type: ignore[type-arg]
            return "ok"

    def test_created_on_a_route_whose_status_is_201_is_refused(
        self, select_routes: SelectRoutes, prepare_route: PrepareRoute
    ) -> None:
        _, interface = prepare_route(self.CreatesOrReturns, status_code=201)

        with pytest.raises(InterfaceCompilationError, match="201"):
            select_routes(interface)

    def test_a_201_route_is_refused_when_its_declaration_is_read(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        route = make(
            RestRoute, use_case=self.CreatesOrReturns, method="POST", path="/", status_code=201
        )
        orders = rest_interface(route, prefix="/orders")

        with pytest.raises(InterfaceCompilationError, match="has status_code 201"):
            RouteSources.from_interfaces(python=[orders])

    @pytest.mark.parametrize(
        "use_case",
        [WrapsAnotherType, CreatedTwice, OnlyCreated, BareCreated],
        ids=["wrong-member", "twice", "only-created", "bare"],
    )
    def test_any_other_shape_is_refused(
        self,
        select_routes: SelectRoutes,
        prepare_route: PrepareRoute,
        use_case: type[UseCase[Any, Any]],
    ) -> None:
        _, interface = prepare_route(use_case)

        with pytest.raises(CompilationError, match=r"Created\[T\]"):
            select_routes(interface)


class ItemQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True, rename="camel"):
    owner_id: str | None = None
    limit: int = 50


class ProfileQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    profile: str | None = None


class PathClashQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    item_id: str | None = None


class ListQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    tags: list[str] = []


class Owner(msgspec.Struct, frozen=True):
    name: str


class ObjectQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    owner: Owner | None = None


class UnionQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    key: int | str = 0


class TestDeclaredQuery:
    """A ``Query()`` route accepts only scalar fields that no other parameter claims."""

    _QUERY_SPEC_ERROR = "Query() cannot be combined with a QuerySpec parameter."
    _CLASH = "has the name of a path parameter or of 'profile'."
    _SCALAR = (
        "must be a string (UUID, date-time and other string formats included), integer, "
        "number, boolean, enum or Literal, optionally None."
    )

    class ListItems(UseCase[Any, str]):
        async def execute(self, item_id: str, query: ItemQuery = Query()) -> str:
            return "ok"

    class WithQuerySpec(UseCase[Any, str]):
        async def execute(self, spec: QuerySpec, query: ItemQuery = Query()) -> str:
            return "ok"

    class WithOptionalQuerySpec(UseCase[Any, str]):
        async def execute(self, spec: QuerySpec | None, query: ItemQuery = Query()) -> str:
            return "ok"

    class ProfileField(UseCase[Any, str]):
        async def execute(self, query: ProfileQuery = Query()) -> str:
            return "ok"

    class PathField(UseCase[Any, str]):
        async def execute(self, item_id: str, query: PathClashQuery = Query()) -> str:
            return "ok"

    class ListField(UseCase[Any, str]):
        async def execute(self, query: ListQuery = Query()) -> str:
            return "ok"

    class ObjectField(UseCase[Any, str]):
        async def execute(self, query: ObjectQuery = Query()) -> str:
            return "ok"

    class UnionField(UseCase[Any, str]):
        async def execute(self, query: UnionQuery = Query()) -> str:
            return "ok"

    def test_a_route_without_a_query_binding_has_no_fields(
        self,
        select_routes: SelectRoutes,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
    ) -> None:
        (route,) = rest_compiler.compile_selection(select_routes(rest_interface(_GET)))

        assert route.query_fields == ()

    def test_the_route_holds_the_declared_fields(
        self, select_routes: SelectRoutes, prepare_route: PrepareRoute
    ) -> None:
        compiler, interface = prepare_route(self.ListItems)

        (route,) = compiler.compile_selection(select_routes(interface))

        assert [(f.name, f.required) for f in route.query_fields] == [
            ("ownerId", False),
            ("limit", False),
        ]

    @pytest.mark.parametrize(
        ("use_case", "reason"),
        [
            (WithQuerySpec, _QUERY_SPEC_ERROR),
            (WithOptionalQuerySpec, _QUERY_SPEC_ERROR),
            (ProfileField, f"query field 'profile' {_CLASH}"),
            (PathField, f"query field 'item_id' {_CLASH}"),
            (ListField, f"query field 'tags' {_SCALAR}"),
            (ObjectField, f"query field 'owner' {_SCALAR}"),
            (UnionField, f"query field 'key' {_SCALAR}"),
        ],
        ids=["query-spec", "optional-query-spec", "profile", "path", "list", "object", "union"],
    )
    def test_any_other_declaration_is_refused(
        self,
        select_routes: SelectRoutes,
        prepare_route: PrepareRoute,
        use_case: type[UseCase[Any, Any]],
        reason: str,
    ) -> None:
        compiler, interface = prepare_route(use_case)

        message = f"IFace: route (GET, '/{{item_id}}/children'): {reason}"
        selection = select_routes(interface)
        with pytest.raises(InterfaceCompilationError, match=rf"\A{re.escape(message)}\Z"):
            compiler.compile_selection(selection)


class _ListBooks(UseCase[Book, PageResult[Book] | CursorResult[Book]]):
    async def execute(self, query: QuerySpec) -> PageResult[Book] | CursorResult[Book]:
        raise NotImplementedError


class _BookCard(msgspec.Struct):
    """What a listing shows of a book: no page count."""

    id: int
    title: str


class _ListBookCards(UseCase[Book, PageResult[_BookCard]]):
    async def execute(self, query: QuerySpec) -> PageResult[_BookCard]:
        raise NotImplementedError


class _CountBooks(UseCase[Book, int]):
    async def execute(self, query: QuerySpec) -> int:
        raise NotImplementedError


class _ListAnything(UseCase[Any, str]):
    async def execute(self, query: QuerySpec) -> str:
        return "ok"


class _Blob:
    """A type msgspec cannot describe as a query value."""


class _Opaque(BaseModel):
    __tablename__ = "rest_compiler_opaque"

    id: int = ColumnField(primary_key=True)
    blob: _Blob = ColumnField(String(8))


class _ListOpaque(UseCase[_Opaque, str]):
    async def execute(self, query: QuerySpec) -> str:
        return "ok"


class _BookTitle(msgspec.Struct):
    """A listing that hides the primary key."""

    title: str


class _ListBookTitles(UseCase[Book, PageResult[_BookTitle]]):
    async def execute(self, query: QuerySpec) -> PageResult[_BookTitle]:
        raise NotImplementedError


class _BookView(pydantic.BaseModel):
    """A pydantic listing whose page count is excluded from the output."""

    id: int
    title: str
    pages: int = pydantic.Field(exclude=True)


class _ListBookViews(UseCase[Book, list[_BookView]]):
    async def execute(self, query: QuerySpec) -> list[_BookView]:
        raise NotImplementedError


class _Blobbed(BaseModel):
    __tablename__ = "rest_compiler_blobbed"

    id: bytes = ColumnField(primary_key=True)
    label: str = ColumnField(length=8)


class _ListBlobbed(UseCase[_Blobbed, PageResult[_Blobbed]]):
    async def execute(self, query: QuerySpec) -> PageResult[_Blobbed]:
        raise NotImplementedError


class _JsonKeyed(BaseModel):
    """A key in a JSON column, which no keyset can order."""

    __tablename__ = "rest_compiler_json_keyed"

    id: str = ColumnField(JSON, primary_key=True)
    label: str = ColumnField(length=8)


class _ListJsonKeyed(UseCase[_JsonKeyed, PageResult[_JsonKeyed]]):
    async def execute(self, query: QuerySpec) -> PageResult[_JsonKeyed]:
        raise NotImplementedError


class _Pass(BaseModel):
    __tablename__ = "rest_compiler_passes"

    id: int = ColumnField(primary_key=True)
    ref: UUID


class _ListPasses(UseCase[_Pass, PageResult[_Pass]]):
    async def execute(self, query: QuerySpec) -> PageResult[_Pass]:
        raise NotImplementedError


class _UuidKeyed(BaseModel):
    """A bare ``UUID`` key: a scalar ``Uuid`` column, which a keyset orders."""

    __tablename__ = "rest_compiler_uuid_keyed"

    id: UUID = ColumnField(primary_key=True)
    label: str = ColumnField(length=8)


class _ListUuidKeyed(UseCase[_UuidKeyed, PageResult[_UuidKeyed]]):
    async def execute(self, query: QuerySpec) -> PageResult[_UuidKeyed]:
        raise NotImplementedError


class _ListInvoices(UseCase[AcmeSealedAccount, PageResult[AcmeSealedAccount]]):
    async def execute(self, query: QuerySpec) -> PageResult[AcmeSealedAccount]:
        raise NotImplementedError


_INVOICE_LIST = make(RestRoute, use_case=_ListInvoices, method="GET", path="/")
_BOOK_LIST = make(RestRoute, use_case=_ListBooks, method="GET", path="/")
_CARD_LIST = make(RestRoute, use_case=_ListBookCards, method="GET", path="/")
_TITLE_LIST = make(RestRoute, use_case=_ListBookTitles, method="GET", path="/")
_VIEW_LIST = make(RestRoute, use_case=_ListBookViews, method="GET", path="/")
_ANYTHING = make(RestRoute, use_case=_ListAnything, method="GET", path="/")
_OPAQUE_BLOB = make(RestRoute, use_case=_ListOpaque, method="GET", path="/", filterable=("blob",))
_PASS_LIST = make(RestRoute, use_case=_ListPasses, method="GET", path="/")
_BLOB_LIST = make(RestRoute, use_case=_ListBlobbed, method="GET", path="/")
_UUID_LIST = make(RestRoute, use_case=_ListUuidKeyed, method="GET", path="/")
_JSON_LIST = make(RestRoute, use_case=_ListJsonKeyed, method="GET", path="/")


class TestDeclaredColumns:
    def test_a_field_ref_and_a_column_name_resolve_alike(self, compile_books: CompileBooks) -> None:
        (route,) = compile_books(
            _BOOK_LIST,
            filterable=(F(Book).pages, "title"),
            sortable=("title", F(Book).pages),
        )

        assert route.filter_fields == (("pages", int), ("title", str))
        assert route.sort_fields == ("title", "pages", "id")

    def test_a_route_declaration_overrides_its_interface(self, compile_books: CompileBooks) -> None:
        routes = compile_books(
            _BOOK_LIST,
            dataclasses.replace(_BOOK_LIST, path="/titled", filterable=("title",)),
            dataclasses.replace(_BOOK_LIST, path="/plain", filterable=()),
            filterable=(F(Book).pages,),
        )

        assert [route.filter_fields for route in routes] == [
            (("pages", int),),
            (("title", str),),
            (),
        ]

    def test_an_auto_crud_list_route_takes_its_interface_declaration(
        self, compile_books: CompileBooks
    ) -> None:
        (route,) = compile_books(
            auto=True,
            include=("list",),
            filterable=("title",),
            sortable=("pages",),
        )

        assert (route.filter_fields, route.sort_fields) == ((("title", str),), ("pages", "id"))

    def test_a_route_without_a_query_spec_ignores_an_inherited_declaration(
        self, compile_books: CompileBooks
    ) -> None:
        (route,) = compile_books(_POST, filterable=("title",), sortable=("title",))

        assert (route.filter_fields, route.sort_fields) == ((), ())

    @pytest.mark.parametrize(
        ("route", "kind"),
        [
            (dataclasses.replace(_POST, filterable=("title",)), "filterable"),
            (dataclasses.replace(_POST, sortable=("title",)), "sortable"),
        ],
        ids=["filterable", "sortable"],
    )
    def test_a_route_without_a_query_spec_cannot_declare_columns(
        self, compile_books: CompileBooks, route: RestRoute, kind: str
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match=f"declares {kind}.*no QuerySpec"):
            compile_books(route)

    @pytest.mark.parametrize(
        ("declared", "field"),
        [((F(Shelf).label,), "label"), (("shelf.label",), "shelf.label")],
        ids=["relation-field-ref", "nested-column-name"],
    )
    def test_a_column_the_route_cannot_use_fails_compilation(
        self, compile_books: CompileBooks, declared: tuple[Any, ...], field: str
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match=rf"\(GET, '/'\).*'{field}'"):
            compile_books(dataclasses.replace(_BOOK_LIST, sortable=declared))

    def test_a_use_case_without_a_model_cannot_declare_or_inherit_columns(
        self, compile_books: CompileBooks
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match="declares filterable.*no model"):
            compile_books(dataclasses.replace(_ANYTHING, filterable=("title",)))
        with pytest.raises(InterfaceCompilationError, match="inherits sortable.*no model"):
            compile_books(_ANYTHING, sortable=("title",))

    def test_a_filterable_column_a_query_value_cannot_decode_fails_compilation(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        interface = rest_interface(_OPAQUE_BLOB, prefix="/opaque", model=_Opaque)
        with pytest.raises(InterfaceCompilationError, match=r"\(GET, '/'\).*'blob'"):
            compile_columns(interface)

    @pytest.mark.parametrize("use_case", [_ListBookCards, _CountBooks], ids=["hidden", "untyped"])
    def test_a_sortable_column_the_response_does_not_show_fails_compilation(
        self, compile_books: CompileBooks, use_case: type[UseCase[Any, Any]]
    ) -> None:
        route = make(RestRoute, use_case=use_case, method="GET", path="/", sortable=("pages",))
        with pytest.raises(
            InterfaceCompilationError, match=r"\(GET, '/'\): sortable field 'pages'.*sortable=ALL"
        ):
            compile_books(route)

    @pytest.mark.parametrize("use_case", [_ListBookCards, _CountBooks], ids=["hidden", "untyped"])
    def test_a_filterable_column_the_response_does_not_show_fails_compilation(
        self, compile_books: CompileBooks, use_case: type[UseCase[Any, Any]]
    ) -> None:
        route = make(RestRoute, use_case=use_case, method="GET", path="/", filterable=("pages",))
        with pytest.raises(
            InterfaceCompilationError,
            match=r"\(GET, '/'\): filterable field 'pages'.*filterable=ALL",
        ):
            compile_books(route)

    def test_filterable_all_opens_hidden_columns_and_warns(
        self, compile_books: CompileBooks, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.rest._compiler"):
            (route,) = compile_books(dataclasses.replace(_CARD_LIST, filterable=ALL))

        assert "pages" in dict(route.filter_fields)
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_a_sortable_column_the_response_shows_compiles(
        self, compile_books: CompileBooks
    ) -> None:
        (route,) = compile_books(dataclasses.replace(_CARD_LIST, sortable=("title",)))

        assert route.sort_fields == ("title", "id")

    def test_sortable_all_opens_hidden_columns_and_warns(
        self, compile_books: CompileBooks, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.rest._compiler"):
            (route,) = compile_books(dataclasses.replace(_CARD_LIST, sortable=ALL))

        assert "pages" in route.sort_fields
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_all_resolves_the_root_scalar_columns_and_warns_naming_the_route(
        self, compile_books: CompileBooks, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.rest._compiler"):
            (route,) = compile_books(_BOOK_LIST, filterable=ALL)

        assert dict(route.filter_fields) == {"id": int, "title": str, "pages": int, "shelf_id": int}
        (record,) = caplog.records
        assert record.levelno == logging.WARNING
        assert getattr(record, LogField.HTTP_ROUTE) == "/books/"

    def test_a_uuid_column_is_filterable_sortable_and_in_all(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        declared, everything = compile_columns(
            rest_interface(
                _PASS_LIST,
                prefix="/passes",
                model=_Pass,
                filterable=("ref",),
                sortable=("ref",),
            ),
            rest_interface(
                dataclasses.replace(_PASS_LIST),
                prefix="/all-passes",
                model=_Pass,
                filterable=ALL,
                sortable=ALL,
            ),
        )

        assert (declared.filter_fields, declared.sort_fields) == ((("ref", UUID),), ("ref", "id"))
        assert dict(everything.filter_fields) == {"id": int, "ref": UUID}
        assert set(everything.sort_fields) == {"id", "ref"}

    @pytest.mark.parametrize("kind", ["filterable", "sortable"])
    def test_an_encrypted_column_cannot_be_declared(
        self, kind: str, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        interface = rest_interface(
            dataclasses.replace(_INVOICE_LIST, **{kind: ("iban",)}),
            prefix="/invoices",
            model=AcmeSealedAccount,
        )

        with pytest.raises(InterfaceCompilationError, match=r"\(GET, '/'\).*'iban'"):
            compile_columns(interface)

    def test_all_leaves_an_encrypted_column_out(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        (route,) = compile_columns(
            rest_interface(
                _INVOICE_LIST,
                prefix="/invoices",
                model=AcmeSealedAccount,
                filterable=ALL,
                sortable=ALL,
            )
        )

        assert (route.filter_fields, route.sort_fields) == ((("id", str),), ("id",))


class TestCursorCapableRoutes:
    """A route that can serve cursor pages carries its primary key in every token."""

    def test_a_response_hiding_the_primary_key_fails_compilation(
        self, compile_books: CompileBooks
    ) -> None:
        with pytest.raises(
            InterfaceCompilationError, match=r"\(GET, '/'\): .*primary key 'id'.*sortable=ALL"
        ):
            compile_books(_TITLE_LIST)

    def test_offset_only_pages_may_hide_the_primary_key(self, compile_books: CompileBooks) -> None:
        (route,) = compile_books(_TITLE_LIST, allow_pagination_override=False)

        assert route.sort_fields == ("id",)

    def test_sortable_all_opens_a_hidden_primary_key_and_warns(
        self, compile_books: CompileBooks, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.rest._compiler"):
            (route,) = compile_books(dataclasses.replace(_TITLE_LIST, sortable=ALL))

        assert "id" in route.sort_fields
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_a_primary_key_a_token_cannot_carry_fails_compilation(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        interface = rest_interface(_BLOB_LIST, prefix="/blobs", model=_Blobbed)
        with pytest.raises(InterfaceCompilationError, match=r"primary key 'id'.*cursor"):
            compile_columns(interface)

    def test_a_bare_uuid_primary_key_compiles_on_a_cursor_capable_route(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        (route,) = compile_columns(
            rest_interface(_UUID_LIST, prefix="/uuid-keyed", model=_UuidKeyed)
        )

        assert route.effective_allow_pagination_override is True
        assert route.sort_fields == ("id",)

    def test_a_primary_key_in_a_json_column_fails_compilation(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        interface = rest_interface(_JSON_LIST, prefix="/keyed", model=_JsonKeyed)
        with pytest.raises(InterfaceCompilationError, match=r"primary key 'id'.*cursor"):
            compile_columns(interface)


class TestPydanticResponses:
    def test_a_field_excluded_from_the_output_is_not_shown(
        self, compile_books: CompileBooks
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match="sortable field 'pages'"):
            compile_books(dataclasses.replace(_VIEW_LIST, sortable=("pages",)))

    def test_a_field_in_the_output_is_shown(self, compile_books: CompileBooks) -> None:
        (route,) = compile_books(dataclasses.replace(_VIEW_LIST, sortable=("title",)))

        assert route.sort_fields == ("title", "id")
