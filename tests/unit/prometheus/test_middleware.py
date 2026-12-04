"""Unit tests for PrometheusMiddleware."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from starlette.responses import PlainTextResponse

from loom.prometheus import PrometheusMiddleware

_UNMATCHED_PATH_TEMPLATE = "__unmatched__"
RecordedSamples = Callable[[str], list[tuple[dict[str, str], float]]]


class TestPrometheusMiddlewareHTTP:
    @pytest.fixture
    def registry(self) -> CollectorRegistry:
        return CollectorRegistry()

    @pytest.fixture
    def recorded(self, registry: CollectorRegistry) -> RecordedSamples:
        def samples(name: str) -> list[tuple[dict[str, str], float]]:
            return [
                (sample.labels, sample.value)
                for metric in registry.collect()
                for sample in metric.samples
                if sample.name == name
            ]

        return samples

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
        ("method", "path", "path_template", "status_code"),
        [
            pytest.param("GET", "/products/42", "/products/{product_id}", "200", id="matched"),
            pytest.param(
                "POST", "/products/42", "/products/{product_id}", "405", id="method-not-allowed"
            ),
            pytest.param("GET", "/unknown/42", _UNMATCHED_PATH_TEMPLATE, "404", id="not-found"),
            pytest.param("GET", "/docs", _UNMATCHED_PATH_TEMPLATE, "200", id="starlette-route"),
        ],
    )
    def test_series_carry_the_route_template_and_the_response_status(
        self,
        client: TestClient,
        recorded: RecordedSamples,
        method: str,
        path: str,
        path_template: str,
        status_code: str,
    ) -> None:
        client.request(method, path)

        labels = {"method": method, "path_template": path_template}
        assert recorded("http_requests_total") == [({**labels, "status_code": status_code}, 1.0)]
        assert recorded("http_request_duration_seconds_count") == [(labels, 1.0)]

    def test_series_carry_the_route_template_when_the_handler_raises(
        self, client: TestClient, recorded: RecordedSamples
    ) -> None:
        client.get("/products/42/failure")

        labels = {"method": "GET", "path_template": "/products/{product_id}/failure"}
        ((counted, requests),) = recorded("http_requests_total")
        assert (counted | labels, requests) == (counted, 1.0)
        assert recorded("http_request_duration_seconds_count") == [(labels, 1.0)]

    def test_a_response_sent_before_routing_is_unmatched(
        self, registry: CollectorRegistry, recorded: RecordedSamples
    ) -> None:
        rejecting = PrometheusMiddleware(PlainTextResponse(status_code=401), registry=registry)

        TestClient(rejecting).get("/products/42")

        labels = {"method": "GET", "path_template": _UNMATCHED_PATH_TEMPLATE}
        assert recorded("http_requests_total") == [({**labels, "status_code": "401"}, 1.0)]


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
