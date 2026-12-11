"""What an interface declares, and which routes one composition selects from the declarations."""

from __future__ import annotations

import dataclasses
import types
from typing import Any, TypeVar

import pytest

from loom.core.errors import InvalidValue
from loom.core.identity import Identity
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.markers import Agent, Caller, Input, Mcp
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.model import RestInterface, RestRoute
from loom.rest.selection import InterfaceCompilationError, RouteSources
from loom.testing import make
from tests.unit.rest.doubles import (
    CompositeKeyed,
    CreateUserUseCase,
    GetUserUseCase,
    RestInterfaceFactory,
    UncompiledUseCase,
)

_POST = make(RestRoute, use_case=CreateUserUseCase, method="POST", path="/")
_GET = make(RestRoute, use_case=GetUserUseCase, method="GET", path="/{user_id}")
_GET_ROOT = make(RestRoute, use_case=GetUserUseCase, method="GET", path="")
_UNCOMPILED = make(RestRoute, use_case=UncompiledUseCase, method="GET", path="")
_CRUD_KEYS = (
    ("POST", "/"),
    ("GET", "/{id}"),
    ("GET", "/"),
    ("PATCH", "/{id}"),
    ("DELETE", "/{id}"),
)
_NUMBERED_GETS = tuple(
    make(RestRoute, use_case=GetUserUseCase, method="get", path=f"/{number:02}")
    for number in reversed(range(25))
)


class SelectionItem(BaseModel):
    __tablename__ = "selection_items"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=20)


class Records(RestInterface[CompositeKeyed]):
    prefix = "/records"
    auto = True


_Unbound = TypeVar("_Unbound")


class ReadMine(UseCase[Any, str]):
    async def execute(self, caller: Identity = Caller()) -> str:
        return caller.subject


class AskTriage(UseCase[Any, str]):
    async def execute(
        self,
        cmd: Any = Input(),
        triage: Any = Agent("acme-triage"),
        crm: Any = Mcp("acme-crm", include=["find_*"]),
    ) -> str:
        return "triaged"


class TestDeclaredRoutes:
    def test_auto_declares_every_operation_the_key_addresses(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        items = rest_interface(prefix="/items", model=SelectionItem, auto=True)

        assert tuple((r.method, r.path) for r in items.declared_routes()) == _CRUD_KEYS

    def test_reading_the_declaration_writes_nothing_on_the_class(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        items = rest_interface(prefix="/items", model=SelectionItem, auto=True)

        items.declared_routes()

        assert (items.routes, items.auto_crud_model()) == ((), SelectionItem)

    def test_written_routes_suppress_generation(self, rest_interface: RestInterfaceFactory) -> None:
        items = rest_interface(_POST, prefix="/items", model=SelectionItem, auto=True)

        assert items.declared_routes() == (_POST,)

    def test_include_limits_the_generated_operations(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        items = rest_interface(
            prefix="/items", model=SelectionItem, auto=True, include=("create", "get")
        )

        assert tuple((r.method, r.path) for r in items.declared_routes()) == _CRUD_KEYS[:2]

    def test_a_child_inherits_the_written_routes(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        parent = rest_interface(_POST, prefix="/items")
        child = types.new_class("Child", (parent,))

        assert child.declared_routes() == (_POST,)

    @pytest.mark.parametrize(
        ("own", "declared"),
        [({"auto": False}, ()), ({"include": ("list",)}, (("GET", "/"),))],
        ids=["auto-false", "own-include"],
    )
    def test_a_child_reads_auto_and_include_from_itself(
        self,
        rest_interface: RestInterfaceFactory,
        own: dict[str, Any],
        declared: tuple[tuple[str, str], ...],
    ) -> None:
        parent = rest_interface(prefix="/items", model=SelectionItem, auto=True)
        child = types.new_class("Child", (parent,), exec_body=lambda ns: ns.update(own))

        assert tuple((r.method, r.path) for r in child.declared_routes()) == declared

    def test_an_id_operation_over_a_composite_key_is_refused_when_routes_are_read(
        self,
    ) -> None:
        by_id = types.new_class(
            "ById", (Records,), exec_body=lambda ns: ns.update(include=("get",))
        )

        with pytest.raises(InvalidValue, match=r"\(account_id, id\)"):
            RouteSources.from_interfaces(python=[by_id])

    @pytest.mark.parametrize(
        ("model", "include", "public", "message"),
        [
            (
                SelectionItem,
                ("create",),
                ("get",),
                "IFace: public names ['get'], which include does not generate; "
                "the generated operations are create",
            ),
            (
                SelectionItem,
                (),
                ("fetch",),
                "IFace: public names ['fetch'], which include does not generate; "
                "the generated operations are create, get, list, update, delete",
            ),
            (
                CompositeKeyed,
                (),
                ("get",),
                "IFace: public names ['get'], which include does not generate; "
                "the generated operations are create, list",
            ),
        ],
        ids=["outside-include", "unknown", "composite-key"],
    )
    def test_public_naming_an_operation_not_generated_is_refused(
        self,
        rest_interface: RestInterfaceFactory,
        model: type[Any],
        include: tuple[str, ...],
        public: tuple[str, ...],
        message: str,
    ) -> None:
        items = rest_interface(model=model, auto=True, include=include, public=public)

        with pytest.raises(InvalidValue) as error:
            items.declared_routes()

        assert str(error.value) == message

    @pytest.mark.parametrize(
        ("routes", "auto", "reason"),
        [
            ((_POST,), False, "'auto' is off"),
            ((_POST,), True, "'routes' are written"),
            (
                (),
                True,
                "the model is still a type variable; name it when subclassing the "
                "template (Template[Model])",
            ),
        ],
        ids=["auto-off", "written-routes", "unnamed-model"],
    )
    def test_public_on_an_interface_that_generates_no_crud_is_refused(
        self,
        rest_interface: RestInterfaceFactory,
        routes: tuple[RestRoute, ...],
        auto: bool,
        reason: str,
    ) -> None:
        items = rest_interface(*routes, model=_Unbound, auto=auto, public=("list",))

        with pytest.raises(InvalidValue) as error:
            items.declared_routes()

        assert str(error.value) == (
            "IFace: public ('list',) names auto-CRUD operations, but no CRUD route is "
            f"generated: {reason}; set `public` on each written route instead"
        )


class TestSelection:
    def test_a_python_list_passed_in_is_copied_not_aliased(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        iface = rest_interface(_POST)
        interfaces = [iface]
        sources = RouteSources.from_interfaces(python=interfaces)

        interfaces.append(iface)

        assert len(sources.python) == 1

    def test_a_route_without_a_method_is_refused(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        route = dataclasses.replace(_GET_ROOT, method=None)

        with pytest.raises(InterfaceCompilationError, match=r"is missing 'method'\.$"):
            RouteSources.from_interfaces(python=[rest_interface(route)])

    @pytest.mark.parametrize(
        ("route", "interface_roles", "message"),
        [
            (
                dataclasses.replace(_GET, public=True, requires_roles=("admin",)),
                (),
                "IFace: route (GET, '/{user_id}') is public and requires roles ('admin',); "
                "a public route has no caller to hold a role",
            ),
            (
                dataclasses.replace(_GET, public=True),
                ("admin",),
                "IFace: route (GET, '/{user_id}') is public and requires roles ('admin',); "
                "a public route has no caller to hold a role",
            ),
            (
                dataclasses.replace(_GET, public=True, use_case=ReadMine),
                (),
                "IFace: route (GET, '/{user_id}') is public but ReadMine.execute declares "
                "Caller(); a public route has no caller",
            ),
        ],
        ids=["roles", "interface-roles", "caller"],
    )
    def test_a_public_route_with_a_caller_requirement_is_refused(
        self,
        rest_interface: RestInterfaceFactory,
        route: RestRoute,
        interface_roles: tuple[str, ...],
        message: str,
    ) -> None:
        users = rest_interface(route, requires_roles=interface_roles)

        with pytest.raises(InterfaceCompilationError) as error:
            RouteSources.from_interfaces(python=[users])

        assert str(error.value) == message

    def test_a_public_route_whose_use_case_takes_other_markers_is_selected(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        triage = rest_interface(dataclasses.replace(_GET, public=True, use_case=AskTriage))

        selection = RouteSources.from_interfaces(python=[triage]).select_routes()

        assert selection.published_keys == (("GET", "/users/{user_id}"),)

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
        sources = RouteSources.from_interfaces(
            python=[orders, reports],
            config=[home],
        )
        selection = sources.select_routes(
            served={orders, home},
            disabled=[("get", "/orders/drafts"), ("get", "/reports/private")],
        )

        mounted = rest_compiler.compile_selection(selection)

        assert (
            list(selection.published_keys)
            == [route.key for route in mounted]
            == [("POST", "/orders/recent"), ("GET", "/orders"), ("GET", "/")]
        )

    def test_published_key_uses_root_for_empty_prefix_and_path(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        home = rest_interface(_GET_ROOT, prefix="/", name="Home")

        selection = RouteSources.from_interfaces(python=[home]).select_routes()

        assert selection.published_keys == (("GET", "/"),)

    def test_an_unserved_interface_only_names_the_routes_to_disable(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        orders = rest_interface(_GET_ROOT, prefix="/orders", name="Orders")
        notices = rest_interface(_UNCOMPILED, prefix="/notices", name="Notices")
        sources = RouteSources.from_interfaces(python=[orders, notices])

        selection = sources.select_routes(served={orders}, disabled=[("get", "/notices")])

        assert selection.published_keys == (("GET", "/orders"),)

    def test_a_duplicate_declaration_is_refused_before_any_route_is_disabled(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        users = rest_interface(_POST, dataclasses.replace(_POST, use_case=GetUserUseCase))

        with pytest.raises(InterfaceCompilationError, match=r"duplicate route \(POST, '/'\)"):
            RouteSources.from_interfaces(python=[users])

    def test_an_interface_with_every_route_disabled_is_selected(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        users = rest_interface(_GET)
        sources = RouteSources.from_interfaces(python=[users])

        selection = sources.select_routes(disabled=[("GET", "/users/{user_id}")])

        assert selection.published_keys == ()

    def test_a_served_interface_holds_only_its_own_disabled_routes(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        users = rest_interface(_GET)
        orders = rest_interface(_POST, prefix="/orders", name="Orders")
        sources = RouteSources.from_interfaces(python=[users, orders])

        selection = sources.select_routes(served={orders}, disabled=[("GET", "/users/{user_id}")])

        assert selection.python == sources.select_routes(served={orders}).python

    def test_a_yaml_interface_may_redeclare_a_disabled_python_route(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        sources = RouteSources.from_interfaces(
            python=[rest_interface(_POST, _GET)],
            config=[rest_interface(_GET, name="Yaml")],
        )

        selection = sources.select_routes(disabled=[("GET", "/users/{user_id}")])

        assert selection.published_keys == (
            ("POST", "/users/"),
            ("GET", "/users/{user_id}"),
        )

    def test_disabling_an_operation_include_leaves_out_is_refused(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        items = rest_interface(prefix="/items", model=SelectionItem, auto=True, include=("get",))
        sources = RouteSources.from_interfaces(python=[items])

        with pytest.raises(
            InterfaceCompilationError, match=r"eligible routes are: \(GET, '/items/\{id\}'\)\.$"
        ):
            sources.select_routes(disabled=[("GET", "/items/")])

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
        sources = RouteSources.from_interfaces(**origins)

        with pytest.raises(InterfaceCompilationError) as error:
            sources.select_routes()

        assert str(error.value) == (
            f"route (POST, '/orders') is declared twice: {first_label} ({Orders.__qualname__}) "
            f"and {second_label} ({Duplicate.__qualname__}). "
            f"A route may be declared by only one origin; {advice}"
        )

    @pytest.mark.parametrize(
        ("served", "routes", "copies", "missing", "named", "candidates"),
        [
            (
                None,
                (),
                0,
                [("get", "/orders/missing"), ("DELETE", "/orders/absent")],
                "(DELETE, '/orders/absent'), (GET, '/orders/missing')",
                "no Python-declared route is eligible for disablement.",
            ),
            (
                None,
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
                frozenset(),
                (make(RestRoute, use_case=GetUserUseCase, method="get", path=""),),
                2,
                [("get", "/orders/missing")],
                "(GET, '/orders/missing')",
                "eligible routes are: (GET, '/orders').",
            ),
            (
                None,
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
        rest_interface: RestInterfaceFactory,
        served: frozenset[type[RestInterface[Any]]] | None,
        routes: tuple[RestRoute, ...],
        copies: int,
        missing: list[tuple[str, str]],
        named: str,
        candidates: str,
    ) -> None:
        orders = rest_interface(*routes, prefix="/orders", name="Orders")
        sources = RouteSources.from_interfaces(python=[orders] * copies)

        with pytest.raises(InterfaceCompilationError) as error:
            sources.select_routes(served, missing)

        assert str(error.value) == (
            f"app.rest.disable_routes names {named}, "
            "which matches no route declared by a Python interface. This only covers routes "
            "declared in code (Python RestInterface subclasses) — a config-declared route is "
            "removed by deleting it from app.rest.interfaces, and a route mounted outside "
            "the selected interfaces (e.g. the health check) is never a target. Name the full "
            "path, prefix included, of a Python-declared route that would otherwise be "
            f"published — check for a typo or a route already removed. {candidates}"
        )

    def test_disabling_a_config_route_is_refused(
        self, rest_interface: RestInterfaceFactory
    ) -> None:
        sources = RouteSources.from_interfaces(config=[rest_interface(_GET)])

        with pytest.raises(
            InterfaceCompilationError,
            match="matches no route declared by a Python interface.*"
            "no Python-declared route is eligible for disablement",
        ):
            sources.select_routes(disabled=[("GET", "/users/{user_id}")])
