"""The FastAPI request stack: trace, metrics and CORS middleware, logging left alone."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from starlette.middleware.cors import CORSMiddleware

from loom.core.observability.config import PrometheusObservabilityConfig
from loom.http.asgi import BodySizeLimitMiddleware, TraceIdMiddleware
from loom.http.cors import CorsConfig
from loom.http.fastapi.app import create_app
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.runtime import (
    PrometheusMetrics,
    RestConfig,
    RestDeclaration,
)
from loom.prometheus.middleware import PrometheusMiddleware
from loom.rest.selection import RouteSelection
from loom.testing import make
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.doubles import JwtSection


class TestRequestObservabilityStack:
    @staticmethod
    def _declaration(cors: CorsConfig | None = None) -> RestDeclaration:
        return make(
            RestDeclaration,
            rest=make(RestConfig, cors=cors),
            auth=ResolvedAuth.unauthenticated(),
            metrics=PrometheusMetrics(
                make(PrometheusObservabilityConfig, enabled=True), CollectorRegistry()
            ),
            routes=make(RouteSelection),
            sql=None,
        )

    def test_the_request_stack_always_mounts_the_trace_middleware(self) -> None:
        app = FastAPI()

        self._declaration().mount_request_stack(app)

        assert TraceIdMiddleware in [m.cls for m in app.user_middleware]

    def test_the_request_stack_mounts_metrics_between_cors_and_tracing(self) -> None:
        app = FastAPI()
        declared = self._declaration(make(CorsConfig, allow_origins=("https://app.example",)))

        declared.mount_request_stack(app, scrape_app=app)

        outer_to_inner: list[Any] = [m.cls for m in app.user_middleware]
        assert outer_to_inner == [
            CORSMiddleware,
            PrometheusMiddleware,
            TraceIdMiddleware,
            BodySizeLimitMiddleware,
        ]

    def test_log_disabled_leaves_the_root_handlers_alone(
        self, fixture_project: ProjectFactory
    ) -> None:
        config_path = fixture_project(observability={"log": {"enabled": False}})
        root_handlers = list(logging.getLogger().handlers)

        create_app(config_path, environment="development")

        assert logging.getLogger().handlers == root_handlers

    def test_metrics_publish_the_declared_route_template(
        self, fixture_project: ProjectFactory
    ) -> None:
        config_path = fixture_project(
            observability={"log": {"enabled": False}, "prometheus": {"enabled": True}},
            prefix="/records",
            route_path="/{record_id}",
        )
        app = create_app(
            config_path, metrics_registry=CollectorRegistry(), environment="development"
        )

        with TestClient(app) as client:
            response = client.get("/records/42")
            metrics = client.get("/metrics").text

        assert response.status_code == 200
        assert (
            'http_requests_total{method="GET",path_template="/records/{record_id}",'
            'status_code="200"} 1.0'
        ) in metrics

    @pytest.mark.parametrize(
        ("prometheus", "status"),
        [
            pytest.param({}, 200, id="public-by-default"),
            pytest.param({"public": False}, 401, id="private"),
        ],
    )
    def test_the_public_setting_decides_whether_metrics_need_credentials(
        self,
        prometheus: dict[str, Any],
        status: int,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
    ) -> None:
        config_path = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt_section()}},
            observability={
                "log": {"enabled": False},
                "prometheus": {"enabled": True, **prometheus},
            },
        )
        app = create_app(
            config_path, metrics_registry=CollectorRegistry(), environment="development"
        )

        with TestClient(app) as client:
            answered = client.get("/metrics").status_code

        assert answered == status
