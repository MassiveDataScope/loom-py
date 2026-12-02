from __future__ import annotations

import logging
from functools import partial
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from prometheus_client import CollectorRegistry
from starlette.middleware.cors import CORSMiddleware

from loom.core.observability.config import PrometheusObservabilityConfig
from loom.prometheus.middleware import PrometheusMiddleware
from loom.rest._asgi import BodySizeLimitMiddleware
from loom.rest.compiler import RouteSources
from loom.rest.cors import CorsConfig
from loom.rest.fastapi._auto_auth import _AuthWiring
from loom.rest.fastapi.auto import create_app
from loom.rest.fastapi.runtime import (
    RestDeclaration,
    _mount_metrics,
    _RestConfig,
    mount_request_stack,
)
from loom.rest.middleware import TraceIdMiddleware
from tests.unit.rest._fixture_app import write_project


def _declaration(cors: CorsConfig | None = None) -> RestDeclaration:
    return RestDeclaration(
        name="demo",
        rest=_RestConfig(cors=cors),
        auth=_AuthWiring(authenticator=None, exclude_paths=(), jwt_config=None),
        metrics_cfg=PrometheusObservabilityConfig(enabled=True, config=None),
        routes=RouteSources(),
    )


class TestRequestObservabilityStack:
    def test_the_request_stack_always_mounts_the_trace_middleware(
        self,
    ) -> None:
        app = FastAPI()

        mount_request_stack(app, _declaration())

        assert TraceIdMiddleware in [m.cls for m in app.user_middleware]

    def test_the_request_stack_mounts_metrics_between_cors_and_tracing(
        self,
    ) -> None:
        app = FastAPI()
        declared = _declaration(CorsConfig(allow_origins=("https://app.example",)))

        mount_request_stack(
            app,
            declared,
            mount_metrics=partial(_mount_metrics, app, declared.metrics_cfg, CollectorRegistry()),
        )

        outer_to_inner: list[Any] = [m.cls for m in app.user_middleware]
        assert outer_to_inner == [
            CORSMiddleware,
            PrometheusMiddleware,
            TraceIdMiddleware,
            BodySizeLimitMiddleware,
        ]

    def test_log_disabled_leaves_the_root_handlers_alone(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path, observability={"log": {"enabled": False}})
        root_handlers = list(logging.getLogger().handlers)

        create_app(config_path, environment="development")

        assert logging.getLogger().handlers == root_handlers

    def test_prometheus_enabled_mounts_its_middleware(self, tmp_path: Path) -> None:
        config_path = write_project(
            tmp_path,
            observability={"log": {"enabled": False}, "prometheus": {"enabled": True}},
        )

        app = create_app(
            config_path, metrics_registry=CollectorRegistry(), environment="development"
        )

        assert PrometheusMiddleware in [m.cls for m in app.user_middleware]
