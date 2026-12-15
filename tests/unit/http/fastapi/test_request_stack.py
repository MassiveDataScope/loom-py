"""The FastAPI request stack: trace, metrics and CORS middleware, logging left alone."""

from __future__ import annotations

import logging
import warnings
from typing import Any

import pytest
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from starlette.middleware.cors import CORSMiddleware

from loom.http.asgi import BodySizeLimitMiddleware, TraceIdMiddleware
from loom.http.fastapi.app import create_app
from loom.prometheus.middleware import PrometheusMiddleware
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.doubles import JwtSection


class TestRequestObservabilityStack:
    def test_the_request_stack_always_mounts_the_trace_middleware(
        self, fixture_project: ProjectFactory
    ) -> None:
        app = create_app(fixture_project(), environment="development")

        assert TraceIdMiddleware in [m.cls for m in app.user_middleware]

    def test_the_request_stack_mounts_metrics_between_cors_and_tracing(
        self, fixture_project: ProjectFactory
    ) -> None:
        path = fixture_project(
            rest={"cors": {"allow_origins": ["https://app.example"]}},
            observability={"prometheus": {"enabled": True}},
        )
        app = create_app(path, metrics_registry=CollectorRegistry(), environment="development")

        assert [m.cls for m in app.user_middleware] == [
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
        ("prometheus", "answer"),
        [
            pytest.param({}, (200, 404), id="public-by-default"),
            pytest.param({"public": False}, (401, 401), id="private"),
        ],
    )
    def test_the_public_setting_decides_whether_metrics_need_credentials(
        self,
        prometheus: dict[str, Any],
        answer: tuple[int, int],
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
    ) -> None:
        """The scrape path and its trailing-slash twin lock together."""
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
            scrape, trailing = client.get("/metrics"), client.get("/metrics/")

        assert (scrape.status_code, trailing.status_code) == answer

    def test_public_docs_and_metrics_emit_no_exposure_warning_in_development(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        config_path = fixture_project(
            rest={"auth": {"jwt": jwt_section()}},
            observability={"prometheus": {"enabled": True}},
        )

        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            create_app(config_path, metrics_registry=CollectorRegistry(), environment="development")

        assert [
            str(warning.message)
            for warning in raised
            if str(warning.message).startswith("Authentication is enabled but ")
        ] == []
