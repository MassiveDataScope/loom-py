"""Integration tests — REST layer error mapping.

Verifies that every ``CodedError`` subclass is mapped to the correct HTTP
status code and that the response body carries the expected fields, without
requiring a database or external service: ``HttpTestHarness`` serves the
in-memory product repository, and ``force_error`` / ``simulate_system_error``
inject the failures. FastAPI wraps the error under the ``detail`` key.
"""

from __future__ import annotations

from http import HTTPStatus
from typing import Any, cast

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from loom.core.errors import Conflict, Forbidden, NotFound
from loom.http._asgi import ErrorField
from loom.testing import HttpTestHarness
from tests.helpers.asgi import HttpExceptionRecorder
from tests.helpers.deep_json import assert_too_deep_for_msgspec, fixed_thread_stack, nested_array
from tests.integration.core.rest.doubles import FailingProductClient
from tests.integration.fake_repo.product.fake import InMemoryProductRepository
from tests.integration.fake_repo.product.interface import ProductRestInterface
from tests.integration.fake_repo.product.model import Product

_INTERNAL_ERROR = (
    b'{"code":"internal_error","message":"An unexpected error occurred","trace_id":""}'
)


class TestValidationErrors:
    @pytest.mark.parametrize(
        ("payload", "violations"),
        [
            (
                {"name": "   ", "price": 10.0},
                [{"field": "name", "message": "name must not be blank"}],
            ),
            (
                {"name": "Widget", "price": -5.0},
                [{"field": "price", "message": "price must be positive"}],
            ),
            (
                {"name": "  ", "price": -1.0},
                [
                    {"field": "name", "message": "name must not be blank"},
                    {"field": "price", "message": "price must be positive"},
                ],
            ),
        ],
        ids=["blank-name", "negative-price", "both-together"],
    )
    def test_a_rule_violation_returns_422_with_every_violation(
        self, payload: dict[str, Any], violations: list[dict[str, str]], product_client: TestClient
    ) -> None:
        resp = product_client.post("/products/", json=payload)

        assert (
            resp.status_code,
            resp.json()["detail"]["code"],
            resp.json()["detail"]["violations"],
        ) == (
            HTTPStatus.UNPROCESSABLE_ENTITY,
            "rule_violations",
            violations,
        )

    def test_patch_empty_payload_returns_422(self, product_client: TestClient) -> None:
        resp = product_client.patch("/products/99", json={})

        assert resp.status_code == HTTPStatus.UNPROCESSABLE_ENTITY


_MALFORMED_BODY_MESSAGE = "Request body is not valid JSON"


class TestMalformedBody:
    @pytest.mark.parametrize(
        "body",
        [b"{not json", b"", b"\xff\xfe", b'{"name": "\xff", "price": 1.0}'],
        ids=["syntax", "empty", "not_utf8", "not_utf8_in_string"],
    )
    def test_malformed_body_returns_400_with_error_body(
        self, product_client: TestClient, body: bytes
    ) -> None:
        resp = product_client.post(
            "/products/", content=body, headers={"content-type": "application/json"}
        )

        assert (resp.status_code, resp.json()) == (
            HTTPStatus.BAD_REQUEST,
            {
                "detail": {
                    "trace_id": None,
                    "code": "bad_request",
                    "message": _MALFORMED_BODY_MESSAGE,
                }
            },
        )

    def test_malformed_body_is_not_echoed(self, product_client: TestClient) -> None:
        resp = product_client.patch(
            "/products/1",
            content=b'{"name": "echo-marker',
            headers={"content-type": "application/json"},
        )

        assert (resp.status_code, "echo-marker" in resp.text) == (HTTPStatus.BAD_REQUEST, False)

    def test_the_400_reaches_a_custom_handler_keyed_by_error_field(
        self, product_client: TestClient
    ) -> None:
        """The router's own refusal keys its detail like a mapped error."""
        recorder = HttpExceptionRecorder()
        cast(FastAPI, product_client.app).add_exception_handler(HTTPException, recorder)

        product_client.post("/products/", content=b"{not json")

        [refusal] = recorder.seen
        assert [type(key) for key in refusal.detail] == [ErrorField] * 3

    def test_too_deeply_nested_body_returns_400(self, product_client: TestClient) -> None:
        body = nested_array()
        assert_too_deep_for_msgspec(body)

        with fixed_thread_stack():
            resp = product_client.post(
                "/products/", content=body, headers={"content-type": "application/json"}
            )

        assert (resp.status_code, resp.json()["detail"]["message"]) == (
            HTTPStatus.BAD_REQUEST,
            _MALFORMED_BODY_MESSAGE,
        )

    def test_route_without_input_ignores_the_body(self, product_client: TestClient) -> None:
        resp = product_client.request(
            "GET",
            "/products/1",
            content=b"{not json",
            headers={"content-type": "application/json"},
        )

        assert resp.status_code == HTTPStatus.OK


_NOT_AN_OBJECT_MESSAGE = "Request body must be a JSON object"


class TestBoundaryValidation:
    def test_well_formed_body_of_wrong_type_stays_422(self, product_client: TestClient) -> None:
        resp = product_client.post("/products/", json={"name": "Widget", "price": "free"})

        assert (resp.status_code, resp.json()["detail"]["code"]) == (
            HTTPStatus.UNPROCESSABLE_ENTITY,
            "boundary_validation",
        )

    @pytest.mark.parametrize(
        "body", [b"[1]", b'"x"', b"1", b"null"], ids=["array", "string", "number", "null"]
    )
    def test_non_object_body_returns_422_boundary_validation(
        self, product_client: TestClient, body: bytes
    ) -> None:
        resp = product_client.post(
            "/products/", content=body, headers={"content-type": "application/json"}
        )

        assert (resp.status_code, resp.json()) == (
            HTTPStatus.UNPROCESSABLE_ENTITY,
            {
                "detail": {
                    "trace_id": None,
                    "code": "boundary_validation",
                    "message": _NOT_AN_OBJECT_MESSAGE,
                    "violations": [{"field": "body", "message": _NOT_AN_OBJECT_MESSAGE}],
                }
            },
        )

    def test_non_object_body_is_not_echoed(self, product_client: TestClient) -> None:
        resp = product_client.patch("/products/1", json=["echo-marker"])

        assert (resp.status_code, "echo-marker" in resp.text) == (
            HTTPStatus.UNPROCESSABLE_ENTITY,
            False,
        )


class TestForcedErrors:
    @pytest.mark.parametrize(
        ("method", "error", "request_", "status", "detail"),
        [
            (
                "get_by_id",
                NotFound("Product", id=99),
                ("GET", "/products/99", None),
                HTTPStatus.NOT_FOUND,
                {
                    "trace_id": None,
                    "code": "not_found",
                    "message": "Product with id=99 not found",
                    "entity": "Product",
                    "id": 99,
                },
            ),
            (
                "create",
                Conflict("Product already exists"),
                ("POST", "/products/", {"name": "Widget", "price": 10.0}),
                HTTPStatus.CONFLICT,
                {"trace_id": None, "code": "conflict", "message": "Product already exists"},
            ),
            (
                "update",
                Forbidden("not allowed"),
                ("PATCH", "/products/1", {"price": 5.0}),
                HTTPStatus.FORBIDDEN,
                {"trace_id": None, "code": "forbidden", "message": "not allowed"},
            ),
        ],
        ids=["not-found", "conflict", "forbidden"],
    )
    def test_a_coded_error_answers_its_status_and_detail(
        self,
        method: str,
        error: Exception,
        request_: tuple[str, str, dict[str, Any] | None],
        status: int,
        detail: dict[str, Any],
        failing_product_client: FailingProductClient,
    ) -> None:
        http_method, path, payload = request_

        resp = failing_product_client(method, error).request(http_method, path, json=payload)

        assert (resp.status_code, resp.json()) == (status, {"detail": detail})

    def test_a_simulated_system_error_returns_the_fixed_500(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryProductRepository())
        harness.simulate_system_error(Product, "create")
        client = harness.build_app(interfaces=[ProductRestInterface])

        resp = client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert (resp.status_code, resp.content) == (500, _INTERNAL_ERROR)

    def test_an_unhandled_runtime_error_returns_the_fixed_500(
        self, failing_product_client: FailingProductClient
    ) -> None:
        client = failing_product_client("create", RuntimeError("unexpected crash"))

        resp = client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert (resp.status_code, resp.content) == (500, _INTERNAL_ERROR)
