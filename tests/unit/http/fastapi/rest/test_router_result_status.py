"""The success status a REST route answers follows the use case's result."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest

from loom.core.use_case import Created
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from tests.helpers.openapi import COMPONENT_REF, InterfaceDocument
from tests.unit.http.fastapi.rest.doubles import RestClient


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


_ORDER_VIEW = {"$ref": f"{COMPONENT_REF}OrderView"}


class TestResultStatus:
    def test_a_created_result_without_location_sends_no_location(
        self, rest_client: RestClient
    ) -> None:
        response = rest_client(AcmeOrderStatusApi).put("/orders/fresh-1")

        assert (response.status_code, "Location" in response.headers) == (201, False)

    @pytest.mark.parametrize(
        ("interface", "url", "status"),
        [(AcmeOrderStatusApi, "/orders/old-1", 200), (AcceptedOrders, "/accepted/old-1", 202)],
        ids=["route-default", "route-declared"],
    )
    def test_any_other_result_answers_the_route_status(
        self, rest_client: RestClient, interface: type[RestInterface[Any]], url: str, status: int
    ) -> None:
        response = rest_client(interface).put(url)

        assert (response.status_code, response.json()) == (status, {"order_id": "old-1"})

    @pytest.mark.parametrize("status", ["200", "201"], ids=["route-status", "created"])
    def test_openapi_documents_both_statuses_with_the_same_schema(
        self, openapi_document: InterfaceDocument, status: str
    ) -> None:
        document = openapi_document(AcmeOrderStatusApi)

        schema = document.response_schema("/orders/{order_id}", "put", status)

        assert schema == _ORDER_VIEW

    def test_openapi_documents_the_location_header_on_created_only(
        self, openapi_document: InterfaceDocument
    ) -> None:
        responses = openapi_document(AcmeOrderStatusApi).responses("/orders/{order_id}", "put")

        assert (responses["201"]["headers"], "headers" in responses["200"]) == (
            {
                "Location": {
                    "description": "URI of the created resource, when the use case gives one.",
                    "schema": {"type": "string", "format": "uri-reference"},
                }
            },
            False,
        )

    def test_openapi_of_a_route_without_created_is_unchanged(
        self, openapi_document: InterfaceDocument
    ) -> None:
        document = openapi_document(AcmeOrderStatusApi)

        responses = document.responses("/orders/{order_id}")

        assert ("201" in responses, document.response_schema("/orders/{order_id}")) == (
            False,
            _ORDER_VIEW,
        )

    @pytest.mark.parametrize(
        "path", ["/undocumented/anything", "/undocumented/opaque"], ids=["any", "opaque"]
    )
    def test_a_result_without_json_schema_documents_no_success_body(
        self, openapi_document: InterfaceDocument, path: str
    ) -> None:
        responses = openapi_document(Undocumented).responses(path)

        assert set(responses) == {"200"}
