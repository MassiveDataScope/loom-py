"""Unit tests for RestRoute, RestInterface, RestApiDefaults, and PaginationMode."""

from __future__ import annotations

import pytest

from loom.core.stores.repository import PaginationMode
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from tests.unit.rest.doubles import CreateUserUseCase, ListUsersUseCase


class TestRestRoute:
    def test_rest_route_required_fields(
        self,
    ) -> None:
        route = RestRoute(use_case=CreateUserUseCase, method="POST", path="/")
        assert route.use_case is CreateUserUseCase
        assert route.method == "POST"
        assert route.path == "/"

    def test_rest_route_defaults(
        self,
    ) -> None:
        route = RestRoute(use_case=CreateUserUseCase, method="GET", path="/")
        assert route.summary == ""
        assert route.description == ""
        assert route.status_code == 200
        assert route.pagination_mode is None
        assert route.allow_pagination_override is None
        assert route.profile_default == ""
        assert route.allowed_profiles == ()
        assert route.expose_profile is False

    def test_rest_route_is_frozen(
        self,
    ) -> None:
        route = RestRoute(use_case=CreateUserUseCase, method="POST", path="/")
        with pytest.raises((AttributeError, TypeError)):
            route.method = "GET"  # type: ignore[misc]

    def test_rest_route_with_all_fields(
        self,
    ) -> None:
        route = RestRoute(
            use_case=CreateUserUseCase,
            method="POST",
            path="/",
            summary="Create user",
            description="Creates a new user account",
            status_code=201,
            pagination_mode=PaginationMode.CURSOR,
            allow_pagination_override=False,
            profile_default="detail",
            allowed_profiles=("detail", "summary"),
            expose_profile=True,
        )
        assert route.status_code == 201
        assert route.pagination_mode == PaginationMode.CURSOR
        assert route.allow_pagination_override is False
        assert route.expose_profile is True


class TestRestInterface:
    def test_rest_interface_defaults(
        self,
    ) -> None:
        class EmptyInterface(RestInterface[str]):
            prefix = "/test"

        assert EmptyInterface.prefix == "/test"
        assert EmptyInterface.tags == ()
        assert EmptyInterface.auto is False
        assert EmptyInterface.include == ()
        assert EmptyInterface.routes == ()
        assert EmptyInterface.pagination_mode is None
        assert EmptyInterface.allow_pagination_override is None
        assert EmptyInterface.profile_default == ""
        assert EmptyInterface.allowed_profiles == ()
        assert EmptyInterface.expose_profile is False

    def test_rest_interface_subclass_overrides(
        self,
    ) -> None:
        create = RestRoute(use_case=CreateUserUseCase, method="POST", path="/")
        list_route = RestRoute(use_case=ListUsersUseCase, method="GET", path="/")

        class UserInterface(RestInterface[str]):
            prefix = "/users"
            tags = ("Users",)
            auto = True
            include = ("create", "list")
            routes = (create, list_route)
            pagination_mode = PaginationMode.CURSOR
            allow_pagination_override = False
            profile_default = "summary"
            allowed_profiles = ("summary", "detail")
            expose_profile = True

        assert UserInterface.prefix == "/users"
        assert UserInterface.tags == ("Users",)
        assert UserInterface.auto is True
        assert UserInterface.pagination_mode == PaginationMode.CURSOR
        assert UserInterface.allow_pagination_override is False
        assert len(UserInterface.routes) == 2
        assert UserInterface.expose_profile is True

    def test_rest_interface_is_generic(
        self,
    ) -> None:
        class TypedInterface(RestInterface[str]):
            prefix = "/items"

        # Just checking no runtime error on instantiation / class access
        assert TypedInterface.prefix == "/items"


class TestRestApiDefaults:
    def test_rest_api_defaults_default_values(
        self,
    ) -> None:
        d = RestApiDefaults()
        assert d.pagination_mode == PaginationMode.OFFSET
        assert d.allow_pagination_override is True
        assert d.profile_default == "default"
        assert d.allowed_profiles == ()

    def test_rest_api_defaults_custom(
        self,
    ) -> None:
        d = RestApiDefaults(
            pagination_mode=PaginationMode.CURSOR,
            allow_pagination_override=False,
            profile_default="summary",
            allowed_profiles=("summary", "detail"),
        )
        assert d.pagination_mode == PaginationMode.CURSOR
        assert d.allow_pagination_override is False
        assert d.profile_default == "summary"

    def test_rest_api_defaults_is_frozen(
        self,
    ) -> None:
        d = RestApiDefaults()
        with pytest.raises((AttributeError, TypeError)):
            d.pagination_mode = PaginationMode.CURSOR  # type: ignore[misc]


class TestPaginationMode:
    def test_pagination_mode_values(
        self,
    ) -> None:
        assert PaginationMode.OFFSET.value == "offset"
        assert PaginationMode.CURSOR.value == "cursor"
