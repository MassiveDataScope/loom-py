"""A ``Query()`` route accepts, validates and publishes exactly its declared parameters."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any
from uuid import UUID

import msgspec
import pydantic
import pytest
from pydantic.alias_generators import to_camel

from loom.core.use_case import Query
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from tests.helpers.openapi import OpenApiDocument
from tests.unit.http.fastapi.rest.doubles import (
    QUERY_VALIDATION,
    UNSUPPORTED_QUERY,
    UNSUPPORTED_QUERY_MESSAGE,
    RecordingFactory,
    RestClient,
)

_CUSTOMER = "12345678-1234-5678-1234-567812345678"
_PROFILES = ("default", "detail")
_SECRET = "secret-input-value"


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
            allowed_profiles=_PROFILES,
        ),
        RestRoute(
            use_case=ListOrders,
            method="GET",
            path="/exposed-unused",
            expose_profile=True,
            allowed_profiles=_PROFILES,
        ),
        RestRoute(
            use_case=ListOrdersByProfile,
            method="GET",
            path="/by-profile",
            expose_profile=True,
            allowed_profiles=_PROFILES,
        ),
    )


class TestDeclaredQueryParameters:
    def test_declared_values_reach_execute_typed(self, rest_client: RestClient) -> None:
        response = rest_client(AcmeOrderQueryApi).get(
            "/orders",
            params={
                "customerId": _CUSTOMER,
                "status": "open",
                "changed_since": "2026-09-15T10:00:00+02:00",
                "cursor": "abc",
                "limit": "7",
            },
        )

        assert (response.status_code, response.json()) == (
            200,
            {
                "customerId": _CUSTOMER,
                "status": "open",
                "changed_since": "2026-09-15T10:00:00+02:00",
                "cursor": "abc",
                "limit": 7,
                "flag": False,
            },
        )

    def test_defaults_apply_when_absent(self, rest_client: RestClient) -> None:
        response = rest_client(AcmeOrderQueryApi).get("/orders")

        assert response.json() == {
            "customerId": None,
            "status": None,
            "changed_since": None,
            "cursor": None,
            "limit": 50,
            "flag": False,
        }

    @pytest.mark.parametrize(
        "query",
        ["changed_sinse=2026-01-01T00:00:00Z", "customer_id=x", "limit=5&limit=6"],
        ids=["unknown", "python-name", "repeated"],
    )
    def test_an_unknown_or_repeated_parameter_is_unsupported(
        self, rest_client: RestClient, query: str
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get(f"/orders?{query}")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["message"]) == (
            *UNSUPPORTED_QUERY,
            UNSUPPORTED_QUERY_MESSAGE,
        )

    def test_an_exposed_profile_is_accepted_next_to_the_declared_parameters(
        self, rest_client: RestClient
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get("/orders/by-profile?profile=detail&limit=5")

        assert (response.status_code, response.json()) == (200, ["detail", 5])

    @pytest.mark.parametrize(
        ("query", "field"),
        [
            ("limit=500", "limit"),
            ("status=gone", "status"),
            ("customerId=not-a-uuid", "customerId"),
            ("changed_since=2026-09-15T10:00:00", "changed_since"),
        ],
        ids=["above-maximum", "unknown-enum", "not-a-uuid", "naive-datetime"],
    )
    def test_a_bad_value_is_a_query_validation_error(
        self, rest_client: RestClient, query: str, field: str
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get(f"/orders?{query}")

        detail = response.json()["detail"]
        refusal = (response.status_code, detail["code"], detail["violations"][0]["field"])
        assert (*refusal, len(detail["violations"])) == (*QUERY_VALIDATION, field, 1)

    def test_openapi_publishes_exactly_the_declared_parameters(
        self, rest_client: RestClient
    ) -> None:
        document = OpenApiDocument.served_by(rest_client(AcmeOrderQueryApi))

        parameters = document.parameters("/orders")

        assert (parameters, document.component("OrderStatus")["enum"]) == (
            [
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
            ],
            ["open", "shipped"],
        )

    def test_a_pydantic_query_reaches_execute_validated(self, rest_client: RestClient) -> None:
        response = rest_client(AcmeOrderQueryApi).get("/orders/from-model?status=shipped&limit=3")

        assert (response.status_code, response.json()) == (200, ["shipped", 3])

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            pytest.param("limit=0", QUERY_VALIDATION, id="invalid-value"),
            pytest.param("page=2", UNSUPPORTED_QUERY, id="unknown"),
        ],
    )
    def test_a_pydantic_query_is_refused_like_a_struct(
        self, rest_client: RestClient, query: str, expected: tuple[int, str]
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get(f"/orders/from-model?{query}")

        assert (response.status_code, response.json()["detail"]["code"]) == expected

    def test_a_pydantic_query_publishes_its_fields_without_titles(
        self, rest_client: RestClient
    ) -> None:
        document = OpenApiDocument.served_by(rest_client(AcmeOrderQueryApi))

        parameters = document.parameters("/orders/from-model")

        assert [(p["name"], "title" in p["schema"]) for p in parameters] == [
            ("customerId", False),
            ("status", False),
            ("changed_since", False),
            ("limit", False),
            ("flag", False),
        ]

    @pytest.mark.parametrize(
        "url",
        [
            "/orders?profile=detail",
            "/orders/by-profile?profile=detail&profile=default",
            "/orders/exposed-unused?profile=detail",
            "/orders/unannotated-profile?profile=detail",
        ],
        ids=["not-exposed", "repeated", "not-a-parameter", "unannotated"],
    )
    def test_a_profile_the_route_does_not_expose_or_repeats_is_unsupported(
        self, rest_client: RestClient, url: str
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get(url)

        assert (response.status_code, response.json()["detail"]["code"]) == UNSUPPORTED_QUERY

    @pytest.mark.parametrize(
        "url",
        ["/orders?page=2", "/orders?limit=500", "/orders/by-profile?profile=unknown"],
        ids=["unsupported", "invalid-value", "invalid-profile"],
    )
    def test_a_refused_query_does_not_build_the_use_case(
        self, rest_client: RestClient, recording_factory: RecordingFactory, url: str
    ) -> None:
        response = rest_client(AcmeOrderQueryApi, factory=recording_factory).get(url)

        assert (response.status_code, recording_factory.built) == (400, [])

    @pytest.mark.parametrize("path", ["/orders", "/orders/from-model"], ids=["struct", "pydantic"])
    def test_a_bad_enum_value_is_not_echoed(self, rest_client: RestClient, path: str) -> None:
        response = rest_client(AcmeOrderQueryApi).get(path, params={"status": _SECRET})

        assert (
            response.status_code,
            response.json()["detail"]["code"],
            _SECRET in response.text,
        ) == (
            *QUERY_VALIDATION,
            False,
        )

    def test_a_profile_the_route_does_not_allow_is_a_query_validation_error(
        self, rest_client: RestClient
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get(
            "/orders/by-profile", params={"profile": _SECRET}
        )

        detail = response.json()["detail"]
        assert (
            response.status_code,
            detail["code"],
            detail["violations"],
            _SECRET in response.text,
        ) == (
            *QUERY_VALIDATION,
            [{"field": "profile", "message": "Not a profile this route allows."}],
            False,
        )

    def test_a_field_without_default_is_a_required_parameter(self, rest_client: RestClient) -> None:
        document = OpenApiDocument.served_by(rest_client(AcmeOrderQueryApi))

        parameters = document.parameters("/orders/by-owner")

        assert [(p["name"], p["required"]) for p in parameters] == [
            ("owner", True),
            ("tier", False),
        ]

    def test_a_missing_required_field_is_a_query_validation_error(
        self, rest_client: RestClient
    ) -> None:
        response = rest_client(AcmeOrderQueryApi).get("/orders/by-owner")

        detail = response.json()["detail"]
        refusal = (response.status_code, detail["code"], detail["violations"][0]["field"])
        assert (*refusal, len(detail["violations"])) == (*QUERY_VALIDATION, "owner", 1)
