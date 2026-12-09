"""The success status a REST route answers follows the use case's result."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest
from fastapi.testclient import TestClient

from loom.core.use_case import Created
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from tests.helpers.compiled_routes import MountedApp


class OrderView(msgspec.Struct, frozen=True):
    order_id: str


class CreateOrder(UseCase[Any, OrderView | Created[OrderView]]):
    async def execute(self, order_id: str) -> OrderView | Created[OrderView]:
        view = OrderView(order_id=order_id)
        return Created(view) if order_id.startswith("fresh") else view


class ReadOrder(UseCase[Any, OrderView]):
    async def execute(self, order_id: str) -> OrderView:
        return OrderView(order_id=order_id)


class Opaque:
    pass


class ReturnsAnything(UseCase[Any, Any]):
    async def execute(self) -> Any:
        return {}


class ReturnsOpaque(UseCase[Any, Any]):
    async def execute(self) -> Opaque | Created[Opaque]:
        return Opaque()


class Undocumented(RestInterface[Any]):
    prefix = "/undocumented"
    routes = (
        RestRoute(use_case=ReturnsAnything, method="GET", path="/anything"),
        RestRoute(use_case=ReturnsOpaque, method="GET", path="/opaque"),
    )


class AcmeOrderStatusApi(RestInterface[Any]):
    prefix = "/orders"
    routes = (
        RestRoute(use_case=CreateOrder, method="PUT", path="/{order_id}"),
        RestRoute(use_case=ReadOrder, method="GET", path="/{order_id}"),
    )


class AcceptedOrders(RestInterface[Any]):
    prefix = "/accepted"
    routes = (RestRoute(use_case=CreateOrder, method="PUT", path="/{order_id}", status_code=202),)


class TestResultStatus:
    def test_a_created_result_without_location_sends_no_location(
        self, mounted_app: MountedApp
    ) -> None:
        response = TestClient(mounted_app(AcmeOrderStatusApi)).put("/orders/fresh-1")

        assert response.status_code == 201
        assert "Location" not in response.headers

    @pytest.mark.parametrize(
        ("interface", "url", "status"),
        [(AcmeOrderStatusApi, "/orders/old-1", 200), (AcceptedOrders, "/accepted/old-1", 202)],
    )
    def test_any_other_result_answers_the_route_status(
        self, mounted_app: MountedApp, interface: type[RestInterface[Any]], url: str, status: int
    ) -> None:
        response = TestClient(mounted_app(interface)).put(url)

        assert (response.status_code, response.json()) == (status, {"order_id": "old-1"})

    def test_openapi_documents_both_statuses_with_the_same_schema(
        self, mounted_app: MountedApp
    ) -> None:
        responses = (
            TestClient(mounted_app(AcmeOrderStatusApi))
            .get("/openapi.json")
            .json()["paths"]["/orders/{order_id}"]["put"]["responses"]
        )

        expected = {"$ref": "#/components/schemas/OrderView"}
        assert responses["200"]["content"]["application/json"]["schema"] == expected
        assert responses["201"]["content"]["application/json"]["schema"] == expected
        assert responses["201"]["headers"] == {
            "Location": {
                "description": "URI of the created resource, when the use case gives one.",
                "schema": {"type": "string", "format": "uri-reference"},
            }
        }
        assert "headers" not in responses["200"]

    def test_openapi_of_a_route_without_created_is_unchanged(self, mounted_app: MountedApp) -> None:
        responses = (
            TestClient(mounted_app(AcmeOrderStatusApi))
            .get("/openapi.json")
            .json()["paths"]["/orders/{order_id}"]["get"]["responses"]
        )

        assert "201" not in responses
        assert responses["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/OrderView"
        }

    @pytest.mark.parametrize("path", ["/undocumented/anything", "/undocumented/opaque"])
    def test_a_result_without_json_schema_documents_no_success_body(
        self, mounted_app: MountedApp, path: str
    ) -> None:
        responses = (
            TestClient(mounted_app(Undocumented))
            .get("/openapi.json")
            .json()["paths"][path]["get"]["responses"]
        )

        assert set(responses) == {"200"}
