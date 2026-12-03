"""Unit tests for PrometheusMiddleware."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

from loom.prometheus import PrometheusMiddleware

_UNMATCHED_PATH_TEMPLATE = "__unmatched__"


class TestPrometheusMiddlewareHTTP:
    @pytest.fixture
    def registry(self) -> CollectorRegistry:
        return CollectorRegistry()

    @pytest.fixture
    def client(self, registry: CollectorRegistry) -> TestClient:
        async def read_product(product_id: str) -> str:
            return product_id

        async def fail(product_id: str) -> None:
            raise RuntimeError(product_id)

        app = FastAPI()
        app.add_api_route("/products/{product_id}", read_product, methods=["GET"])
        app.add_api_route("/products/{product_id}/failure", fail, methods=["GET"])
        app.add_middleware(PrometheusMiddleware, registry=registry)
        return TestClient(app, raise_server_exceptions=False)

    @pytest.mark.parametrize(
        ("method", "path", "path_template"),
        [
            pytest.param("GET", "/products/42", "/products/{product_id}", id="matched"),
            pytest.param("POST", "/products/42", "/products/{product_id}", id="method-not-allowed"),
            pytest.param(
                "GET",
                "/products/42/failure",
                "/products/{product_id}/failure",
                id="handler-raises",
            ),
            pytest.param("GET", "/unknown/42", _UNMATCHED_PATH_TEMPLATE, id="not-found"),
        ],
    )
    def test_duration_carries_the_template_of_the_route_that_served_the_request(
        self,
        client: TestClient,
        registry: CollectorRegistry,
        method: str,
        path: str,
        path_template: str,
    ) -> None:
        client.request(method, path)

        assert registry.get_sample_value(
            "http_request_duration_seconds_count",
            {"method": method, "path_template": path_template},
        ) == pytest.approx(1.0)

    @pytest.mark.parametrize(
        ("method", "path", "path_template", "status_code"),
        [
            pytest.param("GET", "/products/42", "/products/{product_id}", "200", id="matched"),
            pytest.param(
                "POST", "/products/42", "/products/{product_id}", "405", id="method-not-allowed"
            ),
            pytest.param("GET", "/unknown/42", _UNMATCHED_PATH_TEMPLATE, "404", id="not-found"),
        ],
    )
    def test_counter_carries_the_route_template_and_the_response_status(
        self,
        client: TestClient,
        registry: CollectorRegistry,
        method: str,
        path: str,
        path_template: str,
        status_code: str,
    ) -> None:
        client.request(method, path)

        assert registry.get_sample_value(
            "http_requests_total",
            {"method": method, "path_template": path_template, "status_code": status_code},
        ) == pytest.approx(1.0)


class TestPrometheusMiddlewareNonHTTP:
    @pytest.mark.asyncio
    async def test_non_http_scope_passed_through(self) -> None:
        called: list[bool] = []

        async def app(scope: Any, receive: Any, send: Any) -> None:
            called.append(True)

        async def _null_receive() -> dict[str, Any]:
            return {}

        async def _null_send(message: Any) -> None:
            pass

        registry = CollectorRegistry()
        mw = PrometheusMiddleware(app, registry=registry)
        await mw({"type": "lifespan"}, _null_receive, _null_send)
        assert called == [True]
