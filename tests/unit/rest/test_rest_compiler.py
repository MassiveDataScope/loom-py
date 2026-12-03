"""Unit tests for RestInterfaceCompiler."""

from __future__ import annotations

import dataclasses
import logging
from typing import Any
from uuid import UUID

import msgspec
import pydantic
import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.log_names import LogField
from loom.core.model import JSON, BaseModel, Cardinality, ColumnField, RelationField, String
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
from tests.unit.rest.doubles import CreateUserUseCase, ListUsersUseCase


class GetUserUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class UncompiledUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


@pytest.fixture
def use_case_compiler() -> UseCaseCompiler:
    compiler = UseCaseCompiler()
    compiler.compile(CreateUserUseCase)
    compiler.compile(GetUserUseCase)
    compiler.compile(ListUsersUseCase)
    return compiler


@pytest.fixture
def rest_compiler(use_case_compiler: UseCaseCompiler) -> RestInterfaceCompiler:
    return RestInterfaceCompiler(use_case_compiler)


class TestRouteSources:
    """A frozen ``RouteSources`` must not alias the caller's own mutable list."""

    def test_a_python_list_passed_in_is_copied_not_aliased(self) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        interfaces = [IFace]
        sources = RouteSources(python=interfaces)
        interfaces.append(IFace)

        assert len(sources.python) == 1

    def test_fields_are_stored_as_tuples(self) -> None:
        sources = RouteSources(disabled=[("GET", "/a")])
        assert isinstance(sources.disabled, tuple)

    def test_published_keys_match_mounted_keys_in_order(
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        class Orders(RestInterface[str]):
            prefix = "/orders/"
            routes = (
                make(RestRoute, use_case=GetUserUseCase, method="post", path="/recent"),
                make(RestRoute, use_case=GetUserUseCase, method="get", path=""),
                make(RestRoute, use_case=GetUserUseCase, method="get", path="/drafts"),
            )

        class Reports(RestInterface[str]):
            prefix = "/reports"
            routes = (
                make(RestRoute, use_case=UncompiledUseCase, method="GET", path="/private"),
                make(RestRoute, use_case=GetUserUseCase, method="GET", path=""),
            )

        class Home(RestInterface[str]):
            prefix = "/"
            routes = (make(RestRoute, use_case=GetUserUseCase, method="get", path=""),)

        sources = make(
            RouteSources,
            python=[Orders, Reports],
            unserved=[Reports],
            config=[Home],
            disabled=[("get", "/orders/drafts"), ("get", "/reports/private")],
        )

        mounted = rest_compiler.compile_sources(sources)
        published = sources.published_keys()

        assert all(isinstance(key, RouteKey) for key in published)
        assert (
            published
            == [route.key for route in mounted]
            == [("POST", "/orders/recent"), ("GET", "/orders"), ("GET", "/")]
        )

    def test_published_key_uses_root_for_empty_prefix_and_path(self) -> None:
        class Home(RestInterface[str]):
            routes = (make(RestRoute, use_case=GetUserUseCase, method="GET", path=""),)

        assert make(RouteSources, python=[Home]).published_keys() == [("GET", "/")]

    def test_an_unserved_interface_only_names_the_routes_to_disable(self) -> None:
        class Orders(RestInterface[str]):
            prefix = "/orders"

        class Notices(RestInterface[str]):
            prefix = "/notices"
            routes = (make(RestRoute, use_case=UncompiledUseCase, method="GET", path=""),)

        sources = make(
            RouteSources,
            python=[Orders, Notices],
            unserved=[Notices],
            disabled=[("get", "/notices")],
        )

        assert (sources.python, sources.disabled_keys()) == ((Orders,), {("GET", "/notices")})


class TestCompile:
    def test_compile_single_route(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        result = rest_compiler.compile(IFace)
        assert len(result) == 1
        assert result[0].route.use_case is CreateUserUseCase

    def test_compile_multiple_routes(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),
                RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),
                RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),
            )

        result = rest_compiler.compile(IFace)
        assert len(result) == 3

    def test_compile_full_path_assembled(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),)

        result = rest_compiler.compile(IFace)
        assert result[0].full_path == "/users/{user_id}"

    def test_compile_prefix_trailing_slash_stripped(
        self,
        rest_compiler: RestInterfaceCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users/"
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        result = rest_compiler.compile(IFace)
        assert result[0].full_path == "/users/"

    def test_compile_is_idempotent(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        first = rest_compiler.compile(IFace)
        second = rest_compiler.compile(IFace)
        assert first is second


class TestPaginationPolicy:
    def test_route_overrides_interface_and_global(
        self,
        use_case_compiler: UseCaseCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            pagination_mode = PaginationMode.OFFSET
            routes = (
                RestRoute(
                    use_case=ListUsersUseCase,
                    method="GET",
                    path="/",
                    pagination_mode=PaginationMode.CURSOR,
                ),
            )

        defaults = RestApiDefaults(pagination_mode=PaginationMode.OFFSET)
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_pagination_mode == PaginationMode.CURSOR

    def test_interface_overrides_global(self, use_case_compiler: UseCaseCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            pagination_mode = PaginationMode.CURSOR
            routes = (RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),)

        defaults = RestApiDefaults(pagination_mode=PaginationMode.OFFSET)
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_pagination_mode == PaginationMode.CURSOR

    def test_global_applied_when_unset(self, use_case_compiler: UseCaseCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            routes = (RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),)

        defaults = RestApiDefaults(pagination_mode=PaginationMode.CURSOR)
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_pagination_mode == PaginationMode.CURSOR

    def test_pagination_override_route_level(self, use_case_compiler: UseCaseCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            allow_pagination_override = True
            routes = (
                RestRoute(
                    use_case=ListUsersUseCase,
                    method="GET",
                    path="/",
                    allow_pagination_override=False,
                ),
            )

        defaults = RestApiDefaults(allow_pagination_override=True)
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_allow_pagination_override is False

    def test_pagination_override_interface_level(self, use_case_compiler: UseCaseCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            allow_pagination_override = False
            routes = (RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),)

        defaults = RestApiDefaults(allow_pagination_override=True)
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_allow_pagination_override is False

    def test_pagination_override_global_default(self, use_case_compiler: UseCaseCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            routes = (RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),)

        defaults = RestApiDefaults(allow_pagination_override=False)
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_allow_pagination_override is False


class TestProfilePolicy:
    def test_profile_default_route_level(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            profile_default = "summary"
            routes = (
                RestRoute(
                    use_case=GetUserUseCase,
                    method="GET",
                    path="/{id}",
                    profile_default="detail",
                ),
            )

        result = rest_compiler.compile(IFace)
        assert result[0].effective_profile_default == "detail"

    def test_profile_default_interface_level(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            profile_default = "summary"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{id}"),)

        result = rest_compiler.compile(IFace)
        assert result[0].effective_profile_default == "summary"

    def test_profile_default_global(self, use_case_compiler: UseCaseCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{id}"),)

        defaults = RestApiDefaults(profile_default="compact")
        result = RestInterfaceCompiler(use_case_compiler, defaults=defaults).compile(IFace)
        assert result[0].effective_profile_default == "compact"

    def test_allowed_profiles_route_level(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            allowed_profiles = ("summary",)
            routes = (
                RestRoute(
                    use_case=GetUserUseCase,
                    method="GET",
                    path="/{id}",
                    allowed_profiles=("detail", "full"),
                ),
            )

        result = rest_compiler.compile(IFace)
        assert result[0].effective_allowed_profiles == ("detail", "full")


class TestErrors:
    def test_compile_missing_prefix_raises(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = ""
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        with pytest.raises(InterfaceCompilationError, match="prefix"):
            rest_compiler.compile(IFace)

    def test_compile_prefix_placeholder_raises(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/customers/{customer_id}/tickets"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),)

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
        self,
        use_case_compiler: UseCaseCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=UncompiledUseCase, method="POST", path="/"),)

        compiler = RestInterfaceCompiler(use_case_compiler)
        with pytest.raises(InterfaceCompilationError, match="not been compiled"):
            compiler.compile(IFace)

    def test_compile_duplicate_method_path_raises(
        self,
        rest_compiler: RestInterfaceCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),
                RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),
            )

        with pytest.raises(InterfaceCompilationError, match="duplicate"):
            rest_compiler.compile(IFace)

    def test_compile_expose_profile_without_allowed_profiles_raises(
        self,
        rest_compiler: RestInterfaceCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(
                    use_case=GetUserUseCase,
                    method="GET",
                    path="/{id}",
                    expose_profile=True,
                    allowed_profiles=(),
                ),
            )

        with pytest.raises(InterfaceCompilationError, match="expose_profile"):
            rest_compiler.compile(IFace)

    def test_compile_expose_profile_with_allowed_profiles_ok(
        self,
        rest_compiler: RestInterfaceCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(
                    use_case=GetUserUseCase,
                    method="GET",
                    path="/{id}",
                    expose_profile=True,
                    allowed_profiles=("detail",),
                ),
            )

        result = rest_compiler.compile(IFace)
        assert result[0].effective_expose_profile is True

    def test_compile_expose_profile_from_interface_with_allowed_profiles_ok(
        self,
        rest_compiler: RestInterfaceCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            expose_profile = True
            allowed_profiles = ("detail",)
            routes = (
                RestRoute(
                    use_case=GetUserUseCase,
                    method="GET",
                    path="/{id}",
                ),
            )

        result = rest_compiler.compile(IFace)
        assert result[0].effective_expose_profile is True

    def test_compile_expose_profile_from_interface_without_allowed_profiles_raises(
        self,
        rest_compiler: RestInterfaceCompiler,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            expose_profile = True
            allowed_profiles = ()
            routes = (
                RestRoute(
                    use_case=GetUserUseCase,
                    method="GET",
                    path="/{id}",
                ),
            )

        with pytest.raises(InterfaceCompilationError, match="profile exposure"):
            rest_compiler.compile(IFace)


class TestReadOnly:
    def test_get_route_is_read_only(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{id}"),)

        result = rest_compiler.compile(IFace)
        assert result[0].read_only is True

    def test_post_route_is_not_read_only(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        result = rest_compiler.compile(IFace)
        assert result[0].read_only is False

    def test_mixed_routes_read_only_per_method(self, rest_compiler: RestInterfaceCompiler) -> None:
        class IFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(use_case=GetUserUseCase, method="GET", path="/{id}"),
                RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),
                RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),
            )

        result = rest_compiler.compile(IFace)
        by_method = {cr.route.method: cr.read_only for cr in result}
        assert by_method["GET"] is True
        assert by_method["POST"] is False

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

        declared: dict[str, list[type[RestInterface[str]]]] = {"python": [], "config": []}
        declared[first_origin].append(Orders)
        declared[second_origin].append(Duplicate)
        sources = make(RouteSources, **declared)

        with pytest.raises(InterfaceCompilationError) as error:
            rest_compiler.compile_sources(sources)

        assert str(error.value) == (
            f"route (POST, '/orders') is declared twice: {first_label} ({Orders.__qualname__}) "
            f"and {second_label} ({Duplicate.__qualname__}). "
            f"A route may be declared by only one origin; {advice}"
        )

    @pytest.mark.parametrize(
        ("origin", "declared", "missing", "named", "candidates"),
        [
            (
                "python",
                [],
                [("get", "/orders/missing"), ("DELETE", "/orders/absent")],
                "(DELETE, '/orders/absent'), (GET, '/orders/missing')",
                "no Python-declared route is eligible for disablement.",
            ),
            (
                "python",
                [("post", ""), ("get", "/00")],
                [("get", "/orders/missing")],
                "(GET, '/orders/missing')",
                "eligible routes are: (GET, '/orders/00'), (POST, '/orders').",
            ),
            (
                "unserved",
                [("get", "")],
                [("get", "/orders/missing")],
                "(GET, '/orders/missing')",
                "eligible routes are: (GET, '/orders').",
            ),
            (
                "python",
                [("get", f"/{number:02}") for number in reversed(range(25))],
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
        origin: str,
        declared: list[tuple[str, str]],
        missing: list[tuple[str, str]],
        named: str,
        candidates: str,
    ) -> None:
        class Orders(RestInterface[str]):
            prefix = "/orders"
            routes = tuple(
                make(RestRoute, use_case=GetUserUseCase, method=method, path=path)
                for method, path in declared
            )

        sources = make(
            RouteSources,
            disabled=missing,
            **{origin: [Orders, Orders] if declared else []},
        )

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
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        class Orders(RestInterface[str]):
            prefix = "/orders"
            routes = (make(RestRoute, use_case=UncompiledUseCase, method="GET", path=""),)

        sources = make(RouteSources, python=[Orders], disabled=[("GET", "/missing")])

        with pytest.raises(InterfaceCompilationError, match="which has not been compiled"):
            rest_compiler.compile_sources(sources)

    def test_python_interfaces_compile_before_config_ones(
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        class PyIFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        class ConfigIFace(RestInterface[str]):
            prefix = "/customers"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),)

        result = rest_compiler.compile_sources(RouteSources(python=[PyIFace], config=[ConfigIFace]))
        assert [r.full_path for r in result] == ["/users/", "/customers/{user_id}"]

    def test_disable_routes_removes_the_named_route(
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        class PyIFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),
                RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),
            )

        result = rest_compiler.compile_sources(
            RouteSources(python=[PyIFace], disabled=[("GET", "/users/{user_id}")])
        )
        assert [r.full_path for r in result] == ["/users/"]

    def test_disabling_a_config_route_names_no_eligible_candidates(
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        """H2: no Python routes exist to name when only config declares any."""

        class ConfigIFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),)

        sources = RouteSources(config=[ConfigIFace], disabled=[("GET", "/users/{user_id}")])
        with pytest.raises(InterfaceCompilationError) as excinfo:
            rest_compiler.compile_sources(sources)
        assert "no Python-declared route is eligible for disablement" in str(excinfo.value)

    def test_disabling_a_python_route_lets_config_redeclare_it(
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        """H1: disable the Python route, redeclare the same path in config — no collision."""

        class PyIFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=CreateUserUseCase, method="GET", path="/{user_id}"),)

        class ConfigIFace(RestInterface[str]):
            prefix = "/users"
            routes = (
                RestRoute(
                    use_case=GetUserUseCase, method="GET", path="/{user_id}", status_code=299
                ),
            )

        result = rest_compiler.compile_sources(
            RouteSources(
                python=[PyIFace], config=[ConfigIFace], disabled=[("GET", "/users/{user_id}")]
            )
        )

        assert len(result) == 1
        assert result[0].interface_name.endswith("ConfigIFace")
        assert result[0].route.status_code == 299

    def test_disabling_a_config_route_is_refused(
        self, rest_compiler: RestInterfaceCompiler
    ) -> None:
        """disable_routes only targets Python-declared routes, never config ones."""

        class ConfigIFace(RestInterface[str]):
            prefix = "/users"
            routes = (RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),)

        sources = RouteSources(config=[ConfigIFace], disabled=[("GET", "/users/{user_id}")])
        with pytest.raises(
            InterfaceCompilationError, match="matches no route declared by a Python interface"
        ):
            rest_compiler.compile_sources(sources)


def _prepare(
    use_case: type[UseCase[Any, Any]], **route: Any
) -> tuple[RestInterfaceCompiler, type[RestInterface[Any]]]:
    """Compile *use_case* and declare it on one route; ``route`` overrides the route fields."""

    class IFace(RestInterface[Any]):
        prefix = "/items"
        routes = (
            RestRoute(
                use_case=use_case, **{"method": "GET", "path": "/{item_id}/children", **route}
            ),
        )

    use_case_compiler = UseCaseCompiler()
    use_case_compiler.compile(use_case)
    return RestInterfaceCompiler(use_case_compiler), IFace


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
            return Created("ok")

    class BareCreated(UseCase[Any, Any]):
        async def execute(self) -> str | Created:  # type: ignore[type-arg]
            return "ok"

    def test_created_on_a_route_whose_status_is_201_is_refused(self) -> None:
        compiler, interface = _prepare(self.CreatesOrReturns, status_code=201)

        with pytest.raises(InterfaceCompilationError, match="201"):
            compiler.compile(interface)

    @pytest.mark.parametrize("use_case", [WrapsAnotherType, CreatedTwice, OnlyCreated, BareCreated])
    def test_any_other_shape_is_refused(self, use_case: type[UseCase[Any, Any]]) -> None:
        compiler, interface = _prepare(use_case)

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

    def test_the_route_holds_the_declared_fields(self) -> None:
        compiler, interface = _prepare(self.ListItems)

        (route,) = compiler.compile(interface)

        assert [(f.name, f.required) for f in route.query_fields] == [
            ("ownerId", False),
            ("limit", False),
        ]

    @pytest.mark.parametrize(
        ("use_case", "reason"),
        [
            (WithQuerySpec, "QuerySpec"),
            (WithOptionalQuerySpec, "QuerySpec"),
            (ProfileField, "'profile'"),
            (PathField, "'item_id'"),
            (ListField, "'tags'"),
            (ObjectField, "'owner'"),
            (UnionField, "'key'"),
        ],
    )
    def test_any_other_declaration_is_refused(
        self, use_case: type[UseCase[Any, Any]], reason: str
    ) -> None:
        compiler, interface = _prepare(use_case)

        with pytest.raises(InterfaceCompilationError, match=reason):
            compiler.compile(interface)


class _Shelf(BaseModel):
    __tablename__ = "rest_compiler_shelves"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField(length=32)


class _Book(BaseModel):
    __tablename__ = "rest_compiler_books"

    id: int = ColumnField(primary_key=True)
    title: str = ColumnField(length=64)
    pages: int = ColumnField()
    notes: dict[str, Any] = ColumnField(JSON)
    shelf_id: int = ColumnField(foreign_key="rest_compiler_shelves.id")
    shelf: _Shelf | None = RelationField(
        foreign_key="shelf_id", cardinality=Cardinality.MANY_TO_ONE
    )


class _ListBooks(UseCase[_Book, PageResult[_Book] | CursorResult[_Book]]):
    async def execute(self, query: QuerySpec) -> PageResult[_Book] | CursorResult[_Book]:
        raise NotImplementedError


class _BookCard(msgspec.Struct):
    """What a listing shows of a book: no page count."""

    id: int
    title: str


class _ListBookCards(UseCase[_Book, PageResult[_BookCard]]):
    async def execute(self, query: QuerySpec) -> PageResult[_BookCard]:
        raise NotImplementedError


class _CountBooks(UseCase[_Book, int]):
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


class _ListBookTitles(UseCase[_Book, PageResult[_BookTitle]]):
    async def execute(self, query: QuerySpec) -> PageResult[_BookTitle]:
        raise NotImplementedError


class _BookView(pydantic.BaseModel):
    """A pydantic listing whose page count is excluded from the output."""

    id: int
    title: str
    pages: int = pydantic.Field(exclude=True)


class _ListBookViews(UseCase[_Book, list[_BookView]]):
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


def _compile_columns(*interfaces: type[RestInterface[Any]]) -> list[Any]:
    compiler = UseCaseCompiler()
    for interface in interfaces:
        for route in interface.routes:
            compiler.compile(route.use_case)
    rest = RestInterfaceCompiler(compiler)
    return [route for interface in interfaces for route in rest.compile(interface)]


class TestDeclaredColumns:
    def test_a_field_ref_and_a_column_name_resolve_alike(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            filterable = (F(_Book).pages, "title")
            sortable = ("title", F(_Book).pages)
            routes = (RestRoute(use_case=_ListBooks, method="GET", path="/"),)

        (route,) = _compile_columns(IFace)

        assert route.filter_fields == (("pages", int), ("title", str))
        assert route.sort_fields == ("title", "pages", "id")

    def test_a_route_declaration_overrides_its_interface(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            filterable = (F(_Book).pages,)
            routes = (
                RestRoute(use_case=_ListBooks, method="GET", path="/"),
                RestRoute(use_case=_ListBooks, method="GET", path="/titled", filterable=("title",)),
                RestRoute(use_case=_ListBooks, method="GET", path="/plain", filterable=()),
            )

        routes = _compile_columns(IFace)

        assert [route.filter_fields for route in routes] == [
            (("pages", int),),
            (("title", str),),
            (),
        ]

    def test_an_auto_crud_list_route_takes_its_interface_declaration(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            auto = True
            include = ("list",)
            filterable = ("title",)
            sortable = ("pages",)

        (route,) = _compile_columns(IFace)

        assert (route.filter_fields, route.sort_fields) == ((("title", str),), ("pages", "id"))

    def test_a_route_without_a_query_spec_ignores_an_inherited_declaration(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            filterable = ("title",)
            sortable = ("title",)
            routes = (RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),)

        (route,) = _compile_columns(IFace)

        assert (route.filter_fields, route.sort_fields) == ((), ())

    @pytest.mark.parametrize("kind", ["filterable", "sortable"])
    def test_a_route_without_a_query_spec_cannot_declare_columns(self, kind: str) -> None:
        route = RestRoute(use_case=CreateUserUseCase, method="POST", path="/")

        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (dataclasses.replace(route, **{kind: ("title",)}),)

        with pytest.raises(InterfaceCompilationError, match=f"declares {kind}.*no QuerySpec"):
            _compile_columns(IFace)

    @pytest.mark.parametrize(
        ("declared", "field"),
        [((F(_Shelf).label,), "label"), (("shelf.label",), "shelf.label")],
    )
    def test_a_column_the_route_cannot_use_fails_compilation(
        self, declared: tuple[Any, ...], field: str
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=_ListBooks, method="GET", path="/", sortable=declared),)

        with pytest.raises(InterfaceCompilationError, match=rf"\(GET, '/'\).*'{field}'"):
            _compile_columns(IFace)

    def test_a_use_case_without_a_model_cannot_declare_or_inherit_columns(self) -> None:
        class Declares(RestInterface[_Book]):
            prefix = "/books"
            routes = (
                RestRoute(use_case=_ListAnything, method="GET", path="/", filterable=("title",)),
            )

        class Inherits(RestInterface[_Book]):
            prefix = "/books"
            sortable = ("title",)
            routes = (RestRoute(use_case=_ListAnything, method="GET", path="/"),)

        with pytest.raises(InterfaceCompilationError, match="declares filterable.*no model"):
            _compile_columns(Declares)
        with pytest.raises(InterfaceCompilationError, match="inherits sortable.*no model"):
            _compile_columns(Inherits)

    def test_a_filterable_column_a_query_value_cannot_decode_fails_compilation(self) -> None:
        class IFace(RestInterface[_Opaque]):
            prefix = "/opaque"
            routes = (
                RestRoute(use_case=_ListOpaque, method="GET", path="/", filterable=("blob",)),
            )

        with pytest.raises(InterfaceCompilationError, match=r"\(GET, '/'\).*'blob'"):
            _compile_columns(IFace)

    @pytest.mark.parametrize("use_case", [_ListBookCards, _CountBooks], ids=["hidden", "untyped"])
    def test_a_sortable_column_the_response_does_not_show_fails_compilation(
        self, use_case: type[UseCase[Any, Any]]
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=use_case, method="GET", path="/", sortable=("pages",)),)

        with pytest.raises(
            InterfaceCompilationError, match=r"\(GET, '/'\): sortable field 'pages'.*sortable=ALL"
        ):
            _compile_columns(IFace)

    @pytest.mark.parametrize("use_case", [_ListBookCards, _CountBooks], ids=["hidden", "untyped"])
    def test_a_filterable_column_the_response_does_not_show_fails_compilation(
        self, use_case: type[UseCase[Any, Any]]
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=use_case, method="GET", path="/", filterable=("pages",)),)

        with pytest.raises(
            InterfaceCompilationError,
            match=r"\(GET, '/'\): filterable field 'pages'.*filterable=ALL",
        ):
            _compile_columns(IFace)

    def test_filterable_all_opens_hidden_columns_and_warns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=_ListBookCards, method="GET", path="/", filterable=ALL),)

        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
            (route,) = _compile_columns(IFace)

        assert "pages" in dict(route.filter_fields)
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_a_sortable_column_the_response_shows_compiles(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (
                RestRoute(use_case=_ListBookCards, method="GET", path="/", sortable=("title",)),
            )

        (route,) = _compile_columns(IFace)

        assert route.sort_fields == ("title", "id")

    def test_sortable_all_opens_hidden_columns_and_warns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=_ListBookCards, method="GET", path="/", sortable=ALL),)

        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
            (route,) = _compile_columns(IFace)

        assert "pages" in route.sort_fields
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_all_resolves_the_root_scalar_columns_and_warns_naming_the_route(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            filterable = ALL
            routes = (RestRoute(use_case=_ListBooks, method="GET", path="/"),)

        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
            (route,) = _compile_columns(IFace)

        assert dict(route.filter_fields) == {"id": int, "title": str, "pages": int, "shelf_id": int}
        (record,) = caplog.records
        assert record.levelno == logging.WARNING
        assert getattr(record, LogField.HTTP_ROUTE) == "/books/"

    def test_a_uuid_column_is_filterable_sortable_and_in_all(self) -> None:
        class Declared(RestInterface[_Pass]):
            prefix = "/passes"
            filterable = ("ref",)
            sortable = ("ref",)
            routes = (RestRoute(use_case=_ListPasses, method="GET", path="/"),)

        class Everything(RestInterface[_Pass]):
            prefix = "/all-passes"
            filterable = ALL
            sortable = ALL
            routes = (RestRoute(use_case=_ListPasses, method="GET", path="/"),)

        declared, everything = _compile_columns(Declared, Everything)

        assert (declared.filter_fields, declared.sort_fields) == ((("ref", UUID),), ("ref", "id"))
        assert dict(everything.filter_fields) == {"id": int, "ref": UUID}
        assert set(everything.sort_fields) == {"id", "ref"}


class TestCursorCapableRoutes:
    """A route that can serve cursor pages carries its primary key in every token."""

    def test_a_response_hiding_the_primary_key_fails_compilation(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=_ListBookTitles, method="GET", path="/"),)

        with pytest.raises(
            InterfaceCompilationError, match=r"\(GET, '/'\): .*primary key 'id'.*sortable=ALL"
        ):
            _compile_columns(IFace)

    def test_offset_only_pages_may_hide_the_primary_key(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            allow_pagination_override = False
            routes = (RestRoute(use_case=_ListBookTitles, method="GET", path="/"),)

        (route,) = _compile_columns(IFace)

        assert route.sort_fields == ("id",)

    def test_sortable_all_opens_a_hidden_primary_key_and_warns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (RestRoute(use_case=_ListBookTitles, method="GET", path="/", sortable=ALL),)

        with caplog.at_level(logging.WARNING, logger="loom.rest.compiler"):
            (route,) = _compile_columns(IFace)

        assert "id" in route.sort_fields
        (record,) = caplog.records
        assert record.msg == RestEvent.COLUMNS_ALL_EXPOSED

    def test_a_primary_key_a_token_cannot_carry_fails_compilation(self) -> None:
        class IFace(RestInterface[_Blobbed]):
            prefix = "/blobs"
            routes = (RestRoute(use_case=_ListBlobbed, method="GET", path="/"),)

        with pytest.raises(InterfaceCompilationError, match=r"primary key 'id'.*cursor"):
            _compile_columns(IFace)

    def test_a_bare_uuid_primary_key_compiles_on_a_cursor_capable_route(self) -> None:
        class IFace(RestInterface[_UuidKeyed]):
            prefix = "/uuid-keyed"
            routes = (RestRoute(use_case=_ListUuidKeyed, method="GET", path="/"),)

        (route,) = _compile_columns(IFace)

        assert route.effective_allow_pagination_override is True
        assert route.sort_fields == ("id",)

    def test_a_primary_key_in_a_json_column_fails_compilation(self) -> None:
        class IFace(RestInterface[_JsonKeyed]):
            prefix = "/keyed"
            routes = (RestRoute(use_case=_ListJsonKeyed, method="GET", path="/"),)

        with pytest.raises(InterfaceCompilationError, match=r"primary key 'id'.*cursor"):
            _compile_columns(IFace)


class TestPydanticResponses:
    def test_a_field_excluded_from_the_output_is_not_shown(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (
                RestRoute(use_case=_ListBookViews, method="GET", path="/", sortable=("pages",)),
            )

        with pytest.raises(InterfaceCompilationError, match="sortable field 'pages'"):
            _compile_columns(IFace)

    def test_a_field_in_the_output_is_shown(self) -> None:
        class IFace(RestInterface[_Book]):
            prefix = "/books"
            routes = (
                RestRoute(use_case=_ListBookViews, method="GET", path="/", sortable=("title",)),
            )

        (route,) = _compile_columns(IFace)

        assert route.sort_fields == ("title", "id")
