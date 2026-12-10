"""Verify the declared middleware through the production HTTP transports."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence

import pytest

from loom.core.config import ConfigError
from tests.unit.serverless.aws.lambda_.http._clients import TRACE_ID, Client
from tests.unit.serverless.aws.lambda_.http._contract_app import bearer
from tests.unit.serverless.aws.lambda_.http.doubles import (
    MiddlewareA,
    MiddlewareWithOption,
    RecordingMiddleware,
)

_PATH = "/items/7"
_ORDER = ("A in", "B in", "B out", "A out")


class TestRestMiddleware:
    def test_runs_in_declared_order_with_identity(
        self, middleware_served: Client, middleware_recording: type[RecordingMiddleware]
    ) -> None:
        reply = middleware_served("GET", _PATH, headers=bearer("alice"))

        assert (reply.status, middleware_recording.events) == (
            200,
            [(step, "alice") for step in _ORDER],
        )

    def test_a_refused_request_crosses_configured_middleware_as_anonymous(
        self, middleware_served: Client, middleware_recording: type[RecordingMiddleware]
    ) -> None:
        """The route refuses, so the middleware around it sees the request and no caller."""
        reply = middleware_served("GET", _PATH)

        assert (reply.status, reply.headers["x-request-id"], middleware_recording.events) == (
            401,
            TRACE_ID,
            [(step, "") for step in _ORDER],
        )

    @pytest.mark.parametrize("entry", ["fastapi", "lambda"], ids=["fastapi", "lambda"])
    @pytest.mark.parametrize(
        "reference",
        [
            "malformed",
            ".relative_module:Middleware",
            "missing_middleware_module:Middleware",
            f"{MiddlewareA.__module__}:MissingMiddleware",
            f"{bearer.__module__}:{bearer.__name__}",
            MiddlewareWithOption.reference(),
        ],
        ids=[
            "malformed",
            "relative-module",
            "missing-module",
            "missing-symbol",
            "not-a-class",
            "required-option",
        ],
    )
    def test_invalid_reference_fails_before_construction(
        self,
        entry: str,
        reference: str,
        middleware_config: Callable[[Sequence[str]], str],
        open_http: Callable[[str, str], Client],
        middleware_recording: type[RecordingMiddleware],
    ) -> None:
        config = middleware_config((MiddlewareA.reference(), reference))

        with pytest.raises(ConfigError, match=re.escape(f"app.rest.middleware[1] {reference!r}")):
            open_http(entry, config)
        assert middleware_recording.constructed == []

    @pytest.mark.parametrize("entry", ["fastapi", "lambda"], ids=["fastapi", "lambda"])
    def test_empty_middleware_keeps_builtin_auth_and_trace(
        self,
        entry: str,
        middleware_config: Callable[[Sequence[str]], str],
        open_http: Callable[[str, str], Client],
    ) -> None:
        served = open_http(entry, middleware_config(()))

        reply = served("GET", _PATH)

        assert (reply.status, reply.headers["x-request-id"]) == (401, TRACE_ID)

    def test_direct_factory_runs_first_middleware_outermost(
        self, direct_middleware_client: Client, middleware_recording: type[RecordingMiddleware]
    ) -> None:
        reply = direct_middleware_client("GET", "/openapi.json")

        assert (reply.status, [step for step, _ in middleware_recording.events]) == (
            200,
            list(_ORDER),
        )
