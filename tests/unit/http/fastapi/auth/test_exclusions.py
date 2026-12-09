"""An authentication exclusion a templated business route captures aborts startup."""

from __future__ import annotations

import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.http.fastapi.auth.exclusions import verify_exclusion_paths

_METRICS = "/metrics"


class TestExclusionCapturedByATemplatedRoute:
    def test_an_exclusion_captured_by_a_templated_route_aborts_startup(
        self, tenant_route_app: FastAPI
    ) -> None:
        """``/metrics`` excluded while ``GET /{tenant}`` exists serves a route anonymously."""
        with pytest.raises(ConfigError, match="business route"):
            verify_exclusion_paths(tenant_route_app, (_METRICS,))

    def test_the_error_names_the_route_that_captures_the_exclusion(
        self, tenant_route_app: FastAPI
    ) -> None:
        """The operator must be told which declaration to fix."""
        with pytest.raises(ConfigError, match=r"/\{tenant\}"):
            verify_exclusion_paths(tenant_route_app, (_METRICS,))

    def test_an_exclusion_matching_only_its_own_literal_route_is_accepted(self) -> None:
        """A real metrics endpoint is exactly what exclusions are for."""
        app = FastAPI()

        @app.get(_METRICS)
        async def metrics() -> str:
            return "ok"

        verify_exclusion_paths(app, (_METRICS,))

    def test_an_exclusion_matching_no_route_is_accepted(self) -> None:
        """Excluding a path nothing serves is useless but not dangerous."""
        verify_exclusion_paths(FastAPI(), ("/nothing-here",))
