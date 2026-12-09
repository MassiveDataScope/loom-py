"""A ``Query()`` route accepts, validates and publishes exactly its declared parameters."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any
from uuid import UUID

import msgspec
import pydantic
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic.alias_generators import to_camel

from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.observability.observability import Observability
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case import Query
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.fastapi._errors import register_error_handlers
from loom.rest.fastapi.app import CompiledApi
from loom.rest.fastapi.router import FastAPIRouter
from loom.rest.model import RestInterface, RestRoute
from loom.rest.selection import RouteSources

_CUSTOMER = "12345678-1234-5678-1234-567812345678"


class OrderStatus(StrEnum):
    OPEN = "open"
    SHIPPED = "shipped"


class OrderQuery(
    msgspec.Struct, frozen=True, kw_only=True, rename="camel", forbid_unknown_fields=True
):
    customer_id: UUID | None = None
    status: OrderStatus | None = None
    changed_since: Annotated[datetime, msgspec.Meta(tz=True)] | None = msgspec.field(
        default=None, name="changed_since"
    )
    cursor: str | None = None
    limit: Annotated[int, msgspec.Meta(ge=1, le=200, description="Rows per page.")] = 50
    flag: bool = False


class ListOrders(UseCase[Any, OrderQuery]):
    async def execute(self, query: OrderQuery = Query()) -> OrderQuery:
        return query


class ModelOrderQuery(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="forbid", alias_generator=to_camel)

    customer_id: UUID | None = None
    status: OrderStatus | None = None
    changed_since: pydantic.AwareDatetime | None = pydantic.Field(
        default=None, alias="changed_since"
    )
    limit: Annotated[int, pydantic.Field(ge=1, le=200)] = 50
    flag: bool = False


class ListOrdersFromModel(UseCase[Any, list[Any]]):
    async def execute(self, query: ModelOrderQuery = Query()) -> list[Any]:
        return [query.status, query.limit]


class OwnerQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    owner: str
    tier: int | None = None


class ListOwnerOrders(UseCase[Any, list[Any]]):
    async def execute(self, query: OwnerQuery = Query()) -> list[Any]:
        return [query.owner, query.tier]


class ListOrdersByProfile(UseCase[Any, list[Any]]):
    async def execute(self, profile: str, query: OrderQuery = Query()) -> list[Any]:
        return [profile, query.limit]


class ListOrdersUnannotatedProfile(UseCase[Any, int]):
    async def execute(self, profile, query: OrderQuery = Query()) -> int:  # type: ignore[no-untyped-def]
        return query.limit


class AcmeOrderQueryApi(RestInterface[Any]):
    prefix = "/orders"
    routes = (
        RestRoute(use_case=ListOrders, method="GET", path=""),
        RestRoute(use_case=ListOrdersFromModel, method="GET", path="/from-model"),
        RestRoute(use_case=ListOwnerOrders, method="GET", path="/by-owner"),
        RestRoute(
            use_case=ListOrdersUnannotatedProfile,
            method="GET",
            path="/unannotated-profile",
            expose_profile=True,
            allowed_profiles=("default", "detail"),
        ),
        RestRoute(
            use_case=ListOrders,
            method="GET",
            path="/exposed-unused",
            expose_profile=True,
            allowed_profiles=("default", "detail"),
        ),
        RestRoute(
            use_case=ListOrdersByProfile,
            method="GET",
            path="/by-profile",
            expose_profile=True,
            allowed_profiles=("default", "detail"),
        ),
    )


class _RecordingFactory(UseCaseFactory):
    def __init__(self) -> None:
        super().__init__(LoomContainer(classify_key=classify_key, implicit=main_repository))
        self.built: list[type[Any]] = []

    def build(self, use_case_type: type[Any]) -> Any:
        self.built.append(use_case_type)
        return super().build(use_case_type)


@pytest.fixture
def factory() -> _RecordingFactory:
    return _RecordingFactory()


@pytest.fixture
def client(factory: _RecordingFactory) -> TestClient:
    compiler = UseCaseCompiler()
    for route in AcmeOrderQueryApi.declared_routes():
        compiler.compile(route.use_case)
        factory.register(route.use_case)
    app = FastAPI()
    register_error_handlers(app)
    registry = FastAPIRouter(app, factory, UseCaseExecutor(compiler), Observability.noop()).mount(
        RestInterfaceCompiler(compiler).compile_selection(
            RouteSources.from_interfaces(python=[AcmeOrderQueryApi]).select_routes()
        )
    )
    CompiledApi._register_openapi_components(app, registry)
    return TestClient(app)


class TestDeclaredQueryParameters:
    def test_declared_values_reach_execute_typed(self, client: TestClient) -> None:
        response = client.get(
            "/orders",
            params={
                "customerId": _CUSTOMER,
                "status": "open",
                "changed_since": "2026-09-15T10:00:00+02:00",
                "cursor": "abc",
                "limit": "7",
            },
        )

        assert response.status_code == 200
        assert response.json() == {
            "customerId": _CUSTOMER,
            "status": "open",
            "changed_since": "2026-09-15T10:00:00+02:00",
            "cursor": "abc",
            "limit": 7,
            "flag": False,
        }

    def test_defaults_apply_when_absent(self, client: TestClient) -> None:
        response = client.get("/orders")

        assert response.json() == {
            "customerId": None,
            "status": None,
            "changed_since": None,
            "cursor": None,
            "limit": 50,
            "flag": False,
        }

    @pytest.mark.parametrize(
        "query", ["changed_sinse=2026-01-01T00:00:00Z", "customer_id=x", "limit=5&limit=6"]
    )
    def test_an_unknown_or_repeated_parameter_is_unsupported(
        self, client: TestClient, query: str
    ) -> None:
        response = client.get(f"/orders?{query}")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"]) == (400, "unsupported_query")
        assert detail["message"] == (
            "The request has a query parameter this route does not accept, or one given twice."
        )

    def test_an_exposed_profile_is_accepted_next_to_the_declared_parameters(
        self,
        client: TestClient,
    ) -> None:
        response = client.get("/orders/by-profile?profile=detail&limit=5")

        assert (response.status_code, response.json()) == (200, ["detail", 5])

    @pytest.mark.parametrize(
        ("query", "field"),
        [
            ("limit=500", "limit"),
            ("status=gone", "status"),
            ("customerId=not-a-uuid", "customerId"),
            ("changed_since=2026-09-15T10:00:00", "changed_since"),
        ],
    )
    def test_a_bad_value_is_a_query_validation_error(
        self, client: TestClient, query: str, field: str
    ) -> None:
        response = client.get(f"/orders?{query}")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"]) == (400, "query_validation")
        assert [violation["field"] for violation in detail["violations"]] == [field]

    def test_openapi_publishes_exactly_the_declared_parameters(self, client: TestClient) -> None:
        document = client.get("/openapi.json").json()

        parameters = document["paths"]["/orders"]["get"]["parameters"]
        assert parameters == [
            {
                "name": "customerId",
                "in": "query",
                "required": False,
                "schema": {"type": "string", "format": "uuid"},
            },
            {
                "name": "status",
                "in": "query",
                "required": False,
                "schema": {"$ref": "#/components/schemas/OrderStatus"},
            },
            {
                "name": "changed_since",
                "in": "query",
                "required": False,
                "schema": {"type": "string", "format": "date-time"},
            },
            {"name": "cursor", "in": "query", "required": False, "schema": {"type": "string"}},
            {
                "name": "limit",
                "in": "query",
                "required": False,
                "schema": {"type": "integer", "minimum": 1, "maximum": 200, "default": 50},
                "description": "Rows per page.",
            },
            {
                "name": "flag",
                "in": "query",
                "required": False,
                "schema": {"type": "boolean", "default": False},
            },
        ]
        assert document["components"]["schemas"]["OrderStatus"]["enum"] == ["open", "shipped"]

    def test_a_pydantic_query_is_accepted_validated_and_published(self, client: TestClient) -> None:
        accepted = client.get("/orders/from-model?status=shipped&limit=3")
        refused = client.get("/orders/from-model?limit=0")
        unknown = client.get("/orders/from-model?page=2")
        operation = client.get("/openapi.json").json()["paths"]["/orders/from-model"]["get"]

        assert (accepted.status_code, accepted.json()) == (200, ["shipped", 3])
        assert (refused.status_code, refused.json()["detail"]["code"]) == (400, "query_validation")
        assert (unknown.status_code, unknown.json()["detail"]["code"]) == (400, "unsupported_query")
        assert all("title" not in parameter["schema"] for parameter in operation["parameters"])
        assert [parameter["name"] for parameter in operation["parameters"]] == [
            "customerId",
            "status",
            "changed_since",
            "limit",
            "flag",
        ]

    @pytest.mark.parametrize(
        "url",
        [
            "/orders?profile=detail",
            "/orders/by-profile?profile=detail&profile=default",
            "/orders/exposed-unused?profile=detail",
            "/orders/unannotated-profile?profile=detail",
        ],
    )
    def test_a_profile_the_route_does_not_expose_or_repeats_is_unsupported(
        self, client: TestClient, url: str
    ) -> None:
        response = client.get(url)

        assert (response.status_code, response.json()["detail"]["code"]) == (
            400,
            "unsupported_query",
        )

    @pytest.mark.parametrize(
        "url", ["/orders?page=2", "/orders?limit=500", "/orders/by-profile?profile=unknown"]
    )
    def test_a_refused_query_does_not_build_the_use_case(
        self, client: TestClient, factory: _RecordingFactory, url: str
    ) -> None:
        response = client.get(url)

        assert response.status_code == 400
        assert factory.built == []

    @pytest.mark.parametrize("path", ["/orders", "/orders/from-model"])
    def test_a_bad_enum_value_is_not_echoed(self, client: TestClient, path: str) -> None:
        response = client.get(path, params={"status": "secret-input-value"})

        assert (response.status_code, response.json()["detail"]["code"]) == (
            400,
            "query_validation",
        )
        assert "secret-input-value" not in response.text

    def test_a_profile_the_route_does_not_allow_is_a_query_validation_error(
        self,
        client: TestClient,
    ) -> None:
        response = client.get("/orders/by-profile", params={"profile": "secret-input-value"})

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"]) == (400, "query_validation")
        assert detail["violations"] == [
            {"field": "profile", "message": "Not a profile this route allows."}
        ]
        assert "secret-input-value" not in response.text

    def test_a_field_without_default_is_a_required_parameter(self, client: TestClient) -> None:
        operation = client.get("/openapi.json").json()["paths"]["/orders/by-owner"]["get"]

        assert [(p["name"], p["required"]) for p in operation["parameters"]] == [
            ("owner", True),
            ("tier", False),
        ]

    def test_a_missing_required_field_is_a_query_validation_error(self, client: TestClient) -> None:
        response = client.get("/orders/by-owner")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"]) == (400, "query_validation")
        assert [violation["field"] for violation in detail["violations"]] == ["owner"]
