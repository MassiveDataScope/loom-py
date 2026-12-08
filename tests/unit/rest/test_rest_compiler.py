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
from loom.core.log_names import LogField
from loom.core.model import JSON, BaseModel, ColumnField, String
from loom.core.stores.repository.query import CursorResult, PageResult, QuerySpec
from loom.core.use_case import Created, Query
from loom.core.use_case.field_ref import F
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import (
    InterfaceCompilationError,
    RestInterfaceCompiler,
    RouteKey,
    RouteSources,
)
from loom.rest.event import RestEvent
from loom.rest.model import ALL, PaginationMode, RestApiDefaults, RestInterface, RestRoute
from loom.testing import make
from tests.unit.rest.doubles import (
    Book,
    CompileBooks,
    CompileColumns,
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
_GET_ROOT = make(RestRoute, use_case=GetUserUseCase, method="GET", path="")
_UNCOMPILED = make(RestRoute, use_case=UncompiledUseCase, method="GET", path="")
_UNCOMPILED_POST = make(RestRoute, use_case=UncompiledUseCase, method="POST", path="/")
_CURSOR: PaginationOptions = {"pagination_mode": PaginationMode.CURSOR}
_OFFSET: PaginationOptions = {"pagination_mode": PaginationMode.OFFSET}
_LOCKED: PaginationOptions = {"allow_pagination_override": False}
_OPEN: PaginationOptions = {"allow_pagination_override": True}
_PROFILE_EXPOSURE_ERROR = (
    r"\AIFace: route \(GET, '/\{id\}'\) has profile exposure enabled but no allowed profiles\. "
    r"Declare at least one allowed profile\.\Z"
)
_NUMBERED_GETS = tuple(
    make(RestRoute, use_case=GetUserUseCase, method="get", path=f"/{number:02}")
    for number in reversed(range(25))
)


class TestRouteSources:
    """A frozen ``RouteSources`` must not alias the caller's own mutable list."""

    def test_a_python_list_passed_in_is_copied_not_aliased(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(_POST)
        interfaces = [iface]
        sources = RouteSources(python=interfaces)
        interfaces.append(iface)

        assert len(sources.python) == 1

    def test_fields_are_stored_as_tuples(self, rest_interface: RestInterfaceFactory) -> None:
        iface = rest_interface(_GET_ROOT, prefix="/a")
        sources = RouteSources(python=[iface], disabled=[("GET", "/a")])
        assert isinstance(sources.disabled, tuple)

    def test_published_keys_match_mounted_keys_in_order(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        orders = rest_interface(
            make(RestRoute, use_case=GetUserUseCase, method="post", path="/recent"),
            make(RestRoute, use_case=GetUserUseCase, method="get", path=""),
            make(RestRoute, use_case=GetUserUseCase, method="get", path="/drafts"),
            prefix="/orders/",
            name="Orders",
        )
        reports = rest_interface(
            make(RestRoute, use_case=UncompiledUseCase, method="GET", path="/private"),
            _GET_ROOT,
            prefix="/reports",
            name="Reports",
        )
        home = rest_interface(dataclasses.replace(_GET_ROOT, method="get"), prefix="/", name="Home")
        sources = make(
            RouteSources,
            python=[orders, reports],
            unserved=[reports],
            config=[home],
            disabled=[("get", "/orders/drafts"), ("get", "/reports/private")],
        )

        mounted = rest_compiler.compile_sources(sources)
        published = sources.published_keys()

        assert sources.python == (orders,)
        assert all(isinstance(key, RouteKey) for key in published)
        assert (
            published
            == [route.key for route in mounted]
            == [("POST", "/orders/recent"), ("GET", "/orders"), ("GET", "/")]
        )

    def test_published_key_uses_root_for_empty_prefix_and_path(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        home = rest_interface(_GET_ROOT, prefix=None, name="Home")

        assert make(RouteSources, python=[home]).published_keys() == [("GET", "/")]

    def test_an_unserved_interface_only_names_the_routes_to_disable(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        orders = rest_interface(prefix="/orders", name="Orders")
        notices = rest_interface(_UNCOMPILED, prefix="/notices", name="Notices")
        sources = make(
            RouteSources,
            python=[orders, notices],
            unserved=[notices],
            disabled=[("get", "/notices")],
        )

        assert sources.python == (orders,)
        assert sources.disabled_keys == {("GET", "/notices")}


class TestCompile:
    def test_compile_single_route(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_POST))
        assert len(result) == 1
        assert result[0].route.use_case is CreateUserUseCase

    def test_compile_multiple_routes(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_POST, _GET, _LIST))
        assert len(result) == 3

    def test_compile_full_path_assembled(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_GET))
        assert result[0].full_path == "/users/{user_id}"

    def test_compile_prefix_trailing_slash_stripped(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_POST, prefix="/users/"))
        assert result[0].full_path == "/users/"

    def test_compile_is_idempotent(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(_POST)
        first = rest_compiler.compile(iface)
        second = rest_compiler.compile(iface)
        assert first is second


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
        use_case_compiler: UseCaseCompiler,
        rest_interface: RestInterfaceFactory,
        on_route: PaginationOptions,
        on_interface: PaginationOptions,
        global_mode: PaginationMode,
    ) -> None:
        route = dataclasses.replace(_LIST, **on_route)
        iface = rest_interface(route, prefix="/items", **on_interface)
        defaults = make(RestApiDefaults, pagination_mode=global_mode)
        (compiled,) = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(iface)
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
        (compiled,) = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(iface)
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
        (route,) = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(iface)

        assert (
            route.effective_allowed_profiles,
            route.effective_requires_roles,
            route.effective_expose_profile,
        ) == expected

    def test_profile_default_route_level(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(
            dataclasses.replace(_GET_ID, profile_default="detail"),
            prefix="/items",
            profile_default="summary",
        )
        result = rest_compiler.compile(iface)
        assert result[0].effective_profile_default == "detail"

    def test_profile_default_interface_level(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(_GET_ID, prefix="/items", profile_default="summary")
        result = rest_compiler.compile(iface)
        assert result[0].effective_profile_default == "summary"

    def test_profile_default_global(
        self, use_case_compiler: UseCaseCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(_GET_ID, prefix="/items")
        result = RestInterfaceCompiler(
            use_case_compiler, defaults=make(RestApiDefaults, profile_default="compact")
        ).compile(iface)
        assert result[0].effective_profile_default == "compact"

    def test_allowed_profiles_route_level(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(
            dataclasses.replace(_GET_ID, allowed_profiles=("detail", "full")),
            prefix="/items",
            allowed_profiles=("summary",),
        )
        result = rest_compiler.compile(iface)
        assert result[0].effective_allowed_profiles == ("detail", "full")


class TestErrors:
    def test_compile_missing_prefix_raises(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match="prefix"):
            rest_compiler.compile(rest_interface(_POST, prefix=""))

    def test_compile_prefix_placeholder_raises(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/customers/{customer_id}/tickets"
            routes = (_GET,)

        with pytest.raises(InterfaceCompilationError) as excinfo:
            rest_compiler.compile(IFace)
        message = str(excinfo.value)
        assert "IFace" in message
        assert "'/customers/{customer_id}/tickets'" in message
        assert "path" in message

    def test_compile_empty_routes_raises(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = ()

        with pytest.raises(InterfaceCompilationError, match="routes"):
            rest_compiler.compile(IFace)

    def test_compile_uncompiled_use_case_raises(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match="not been compiled"):
            rest_compiler.compile(rest_interface(_UNCOMPILED_POST))

    @pytest.mark.parametrize(
        "use_case", [CreateUserUseCase, GetUserUseCase], ids=["same-handler", "other-handler"]
    )
    def test_compile_duplicate_method_path_raises(
        self,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
        use_case: type[UseCase[Any, Any]],
    ) -> None:
        iface = rest_interface(_POST, dataclasses.replace(_POST, use_case=use_case))
        with pytest.raises(InterfaceCompilationError, match="duplicate"):
            rest_compiler.compile(iface)

    def test_compile_expose_profile_without_allowed_profiles_raises(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        route = dataclasses.replace(_GET_ID, expose_profile=True, allowed_profiles=())

        with pytest.raises(InterfaceCompilationError, match=_PROFILE_EXPOSURE_ERROR):
            rest_compiler.compile(rest_interface(route))

    def test_compile_expose_profile_with_allowed_profiles_ok(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        route = dataclasses.replace(_GET_ID, expose_profile=True, allowed_profiles=("detail",))
        result = rest_compiler.compile(rest_interface(route))
        assert result[0].effective_expose_profile is True

    def test_compile_expose_profile_from_interface_with_allowed_profiles_ok(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(
            rest_interface(_GET_ID, expose_profile=True, allowed_profiles=("detail",))
        )
        assert result[0].effective_expose_profile is True

    def test_compile_expose_profile_from_interface_without_allowed_profiles_raises(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match=_PROFILE_EXPOSURE_ERROR):
            rest_compiler.compile(rest_interface(_GET_ID, expose_profile=True, allowed_profiles=()))


class TestReadOnly:
    def test_get_route_is_read_only(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_GET_ID))
        assert result[0].read_only is True

    def test_post_route_is_not_read_only(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_POST))
        assert result[0].read_only is False

    def test_mixed_routes_read_only_per_method(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile(rest_interface(_GET_ID, _POST, _LIST))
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


class TestCompileSources:
    """``compile_sources`` — Python-then-config merge, collision, disablement."""

    @pytest.mark.parametrize(
        ("first_origin", "second_origin", "first_label", "second_label", "advice"),
        [
            (
                "python",
                "python",
                "a Python interface",
                "a Python interface",
                "remove the duplicate declaration.",
            ),
            (
                "config",
                "config",
                "an app.rest.interfaces entry",
                "an app.rest.interfaces entry",
                "remove the duplicate declaration.",
            ),
            (
                "python",
                "config",
                "a Python interface",
                "an app.rest.interfaces entry",
                "disable the Python route and redeclare it in app.rest.interfaces to "
                "change it per environment instead.",
            ),
        ],
        ids=["python", "config", "mixed"],
    )
    def test_collision_message(
        self,
        rest_compiler: RestInterfaceCompiler,
        first_origin: str,
        second_origin: str,
        first_label: str,
        second_label: str,
        advice: str,
    ) -> None:
        class Orders(RestInterface[str]):
            prefix = "/orders"
            routes = (make(RestRoute, use_case=GetUserUseCase, method="POST", path=""),)

        class Duplicate(RestInterface[str]):
            prefix = "/orders"
            routes = (make(RestRoute, use_case=CreateUserUseCase, method="post", path=""),)

        origins: dict[str, list[type[RestInterface[str]]]] = {"python": [], "config": []}
        origins[first_origin].append(Orders)
        origins[second_origin].append(Duplicate)

        with pytest.raises(InterfaceCompilationError) as error:
            rest_compiler.compile_sources(make(RouteSources, **origins))

        assert str(error.value) == (
            f"route (POST, '/orders') is declared twice: {first_label} ({Orders.__qualname__}) "
            f"and {second_label} ({Duplicate.__qualname__}). "
            f"A route may be declared by only one origin; {advice}"
        )

    @pytest.mark.parametrize(
        ("origin", "routes", "copies", "missing", "named", "candidates"),
        [
            (
                "python",
                (),
                0,
                [("get", "/orders/missing"), ("DELETE", "/orders/absent")],
                "(DELETE, '/orders/absent'), (GET, '/orders/missing')",
                "no Python-declared route is eligible for disablement.",
            ),
            (
                "python",
                (
                    make(RestRoute, use_case=GetUserUseCase, method="post", path=""),
                    make(RestRoute, use_case=GetUserUseCase, method="get", path="/00"),
                ),
                2,
                [("get", "/orders/missing")],
                "(GET, '/orders/missing')",
                "eligible routes are: (GET, '/orders/00'), (POST, '/orders').",
            ),
            (
                "unserved",
                (make(RestRoute, use_case=GetUserUseCase, method="get", path=""),),
                2,
                [("get", "/orders/missing")],
                "(GET, '/orders/missing')",
                "eligible routes are: (GET, '/orders').",
            ),
            (
                "python",
                _NUMBERED_GETS,
                2,
                [("get", "/orders/missing")],
                "(GET, '/orders/missing')",
                "eligible routes are: "
                "(GET, '/orders/00'), (GET, '/orders/01'), (GET, '/orders/02'), "
                "(GET, '/orders/03'), (GET, '/orders/04'), (GET, '/orders/05'), "
                "(GET, '/orders/06'), (GET, '/orders/07'), (GET, '/orders/08'), "
                "(GET, '/orders/09'), (GET, '/orders/10'), (GET, '/orders/11'), "
                "(GET, '/orders/12'), (GET, '/orders/13'), (GET, '/orders/14'), "
                "(GET, '/orders/15'), (GET, '/orders/16'), (GET, '/orders/17'), "
                "(GET, '/orders/18'), (GET, '/orders/19'), and 5 more.",
            ),
        ],
        ids=["none", "mixed-methods", "unserved-typo", "capped"],
    )
    def test_unmatched_disabled_message(
        self,
        rest_compiler: RestInterfaceCompiler,
        rest_interface: RestInterfaceFactory,
        origin: str,
        routes: tuple[RestRoute, ...],
        copies: int,
        missing: list[tuple[str, str]],
        named: str,
        candidates: str,
    ) -> None:
        orders = rest_interface(*routes, prefix="/orders", name="Orders")
        sources = make(RouteSources, disabled=missing, **{origin: [orders] * copies})

        with pytest.raises(InterfaceCompilationError) as error:
            rest_compiler.compile_sources(sources)

        assert str(error.value) == (
            f"app.rest.disable_routes names {named}, "
            "which matches no route declared by a Python interface. This only covers routes "
            "declared in code (Python RestInterface subclasses) — a config-declared route is "
            "removed by deleting it from app.rest.interfaces, and a route mounted outside "
            "compile_sources (e.g. the health check) is never a target. Name the full path, "
            "prefix included, of a Python-declared route that would otherwise be published — "
            f"check for a typo or a route already removed. {candidates}"
        )

    def test_a_python_compile_error_precedes_an_unmatched_disable(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        sources = make(
            RouteSources,
            python=[rest_interface(_UNCOMPILED, prefix="/orders")],
            disabled=[("GET", "/missing")],
        )

        with pytest.raises(InterfaceCompilationError, match="which has not been compiled"):
            rest_compiler.compile_sources(sources)

    def test_python_interfaces_compile_before_config_ones(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile_sources(
            make(
                RouteSources,
                python=[rest_interface(_POST)],
                config=[rest_interface(_GET, prefix="/customers")],
            )
        )
        assert [r.full_path for r in result] == ["/users/", "/customers/{user_id}"]

    def test_disable_routes_removes_the_named_route(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        result = rest_compiler.compile_sources(
            make(
                RouteSources,
                python=[rest_interface(_POST, _GET)],
                disabled=[("GET", "/users/{user_id}")],
            )
        )
        assert [r.full_path for r in result] == ["/users/"]

    def test_disabling_a_config_route_names_no_eligible_candidates(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        """H2: no Python routes exist to name when only config declares any."""
        sources = make(
            RouteSources,
            config=[rest_interface(_GET)],
            disabled=[("GET", "/users/{user_id}")],
        )
        with pytest.raises(InterfaceCompilationError) as excinfo:
            rest_compiler.compile_sources(sources)
        assert "no Python-declared route is eligible for disablement" in str(excinfo.value)

    def test_disabling_a_python_route_lets_config_redeclare_it(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        """H1: disable the Python route, redeclare the same path in config — no collision."""

        original = rest_interface(dataclasses.replace(_GET, use_case=CreateUserUseCase))
        replacement = rest_interface(dataclasses.replace(_GET, status_code=299), name="ConfigIFace")
        result = rest_compiler.compile_sources(
            make(
                RouteSources,
                python=[original],
                config=[replacement],
                disabled=[("GET", "/users/{user_id}")],
            )
        )

        assert len(result) == 1
        assert result[0].interface_name.endswith("ConfigIFace")
        assert result[0].route.status_code == 299

    def test_disabling_a_config_route_is_refused(
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        """disable_routes only targets Python-declared routes, never config ones."""
        sources = make(
            RouteSources,
            config=[rest_interface(_GET)],
            disabled=[("GET", "/users/{user_id}")],
        )
        with pytest.raises(
            InterfaceCompilationError, match="matches no route declared by a Python interface"
        ):
            rest_compiler.compile_sources(sources)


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
        self, prepare_route: PrepareRoute
    ) -> None:
        compiler, interface = prepare_route(self.CreatesOrReturns, status_code=201)

        with pytest.raises(InterfaceCompilationError, match="201"):
            compiler.compile(interface)

    @pytest.mark.parametrize(
        "use_case",
        [WrapsAnotherType, CreatedTwice, OnlyCreated, BareCreated],
        ids=["wrong-member", "twice", "only-created", "bare"],
    )
    def test_any_other_shape_is_refused(
        self, prepare_route: PrepareRoute, use_case: type[UseCase[Any, Any]]
    ) -> None:
        compiler, interface = prepare_route(use_case)

        with pytest.raises(InterfaceCompilationError, match=r"Created\[T\]"):
            compiler.compile(interface)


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
        self, rest_compiler: RestInterfaceCompiler, rest_interface: RestInterfaceFactory
    ) -> None:
        (route,) = rest_compiler.compile(rest_interface(_GET))

        assert route.query_fields == ()

    def test_the_route_holds_the_declared_fields(self, prepare_route: PrepareRoute) -> None:
        compiler, interface = prepare_route(self.ListItems)

        (route,) = compiler.compile(interface)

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
        self, prepare_route: PrepareRoute, use_case: type[UseCase[Any, Any]], reason: str
    ) -> None:
        compiler, interface = prepare_route(use_case)

        message = f"IFace: route (GET, '/{{item_id}}/children'): {reason}"
        with pytest.raises(InterfaceCompilationError, match=rf"\A{re.escape(message)}\Z"):
            compiler.compile(interface)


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
        with pytest.raises(InterfaceCompilationError, match=r"\(GET, '/'\).*'blob'"):
            compile_columns(rest_interface(_OPAQUE_BLOB, prefix="/opaque", model=_Opaque))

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
        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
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
        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
            (route,) = compile_books(dataclasses.replace(_CARD_LIST, sortable=ALL))

        assert "pages" in route.sort_fields
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_all_resolves_the_root_scalar_columns_and_warns_naming_the_route(
        self, compile_books: CompileBooks, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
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
        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
            (route,) = compile_books(dataclasses.replace(_TITLE_LIST, sortable=ALL))

        assert "id" in route.sort_fields
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_a_primary_key_a_token_cannot_carry_fails_compilation(
        self, compile_columns: CompileColumns, rest_interface: RestInterfaceFactory
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match=r"primary key 'id'.*cursor"):
            compile_columns(rest_interface(_BLOB_LIST, prefix="/blobs", model=_Blobbed))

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
        with pytest.raises(InterfaceCompilationError, match=r"primary key 'id'.*cursor"):
            compile_columns(rest_interface(_JSON_LIST, prefix="/keyed", model=_JsonKeyed))


class TestPydanticResponses:
    def test_a_field_excluded_from_the_output_is_not_shown(
        self, compile_books: CompileBooks
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match="sortable field 'pages'"):
            compile_books(dataclasses.replace(_VIEW_LIST, sortable=("pages",)))

    def test_a_field_in_the_output_is_shown(self, compile_books: CompileBooks) -> None:
        (route,) = compile_books(dataclasses.replace(_VIEW_LIST, sortable=("title",)))

        assert route.sort_fields == ("title", "id")
