"""The authentication exclusions mounted on an application: read, extended and verified."""

from __future__ import annotations

import re

import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.exclusions import AuthExclusions
from tests.helpers.authenticators import RefusingAuthenticator
from tests.unit.http.fastapi.auth.doubles import METRICS_PATH, ExcludingApp


class TestAuthExclusionsPaths:
    def test_are_the_exclusions_the_middleware_was_mounted_with(
        self, excluding_app: ExcludingApp
    ) -> None:
        exclusions = AuthExclusions(excluding_app("/health", "/docs"))

        assert exclusions.paths == ("/health", "/docs")

    def test_are_none_without_an_authentication_middleware(self) -> None:
        assert AuthExclusions(FastAPI()).paths == ()

    def test_an_unreadable_exclusion_argument_is_refused(self) -> None:
        app = FastAPI()
        app.add_middleware(
            AuthenticationMiddleware, authenticator=RefusingAuthenticator(), exclude_paths="/x"
        )

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "The mounted 'AuthenticationMiddleware' declares an unrecognisable "
                "'exclude_paths' argument, so its authentication exclusions cannot be read "
                "or extended."
            ),
        ):
            _ = AuthExclusions(app).paths


class TestAuthExclusionsAdd:
    def test_extends_the_mounted_exclusions(self, excluding_app: ExcludingApp) -> None:
        app = excluding_app("/health")

        AuthExclusions(app).add(("/card",))

        assert AuthExclusions(app).paths == ("/health", "/card")

    def test_is_refused_once_the_middleware_stack_is_built(
        self, excluding_app: ExcludingApp
    ) -> None:
        app = excluding_app()
        app.middleware_stack = app.build_middleware_stack()

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "Authentication exclusions must be added before the ASGI middleware stack "
                "is built: ['/card'] can no longer be excluded."
            ),
        ):
            AuthExclusions(app).add(("/card",))

    def test_is_refused_without_an_authentication_middleware(self) -> None:
        with pytest.raises(
            ConfigError,
            match=re.escape(
                "No 'AuthenticationMiddleware' is mounted on the application, so ['/card'] "
                "cannot be excluded from authentication. Mount it through create_app() "
                "before adding exclusions."
            ),
        ):
            AuthExclusions(FastAPI()).add(("/card",))


class TestAuthExclusionsVerify:
    def test_an_exclusion_a_templated_route_captures_aborts_startup(
        self, tenant_route_app: FastAPI
    ) -> None:
        """``/metrics`` excluded while ``GET /{tenant}`` exists serves a route anonymously."""
        with pytest.raises(
            ConfigError,
            match=re.escape(
                "Authentication excludes '/metrics', but that path is served by the route "
                "'/{tenant}': the exclusion would answer a business route without any "
                "credentials."
            ),
        ):
            AuthExclusions(tenant_route_app).verify()

    def test_a_templated_route_of_another_method_captures_the_exclusion(
        self, excluding_app: ExcludingApp
    ) -> None:
        """The middleware excludes a path for every method, so a partial match captures it."""
        app = excluding_app(METRICS_PATH)

        @app.post("/{tenant}")
        async def tenant(tenant: str) -> dict[str, str]:
            return {"tenant": tenant}

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "Authentication excludes '/metrics', but that path is served by the route "
                "'/{tenant}': the exclusion would answer a business route without any "
                "credentials."
            ),
        ):
            AuthExclusions(app).verify()

    def test_an_exclusion_matching_only_its_own_literal_route_is_accepted(
        self, excluding_app: ExcludingApp
    ) -> None:
        """A real metrics endpoint is exactly what exclusions are for; no raise is the claim."""
        app = excluding_app(METRICS_PATH)

        @app.get(METRICS_PATH)
        async def metrics() -> str:
            return "ok"

        AuthExclusions(app).verify()

    def test_an_exclusion_matching_no_route_is_accepted(self, excluding_app: ExcludingApp) -> None:
        """Excluding a path nothing serves is useless but not dangerous; no raise is the claim."""
        AuthExclusions(excluding_app("/nothing-here")).verify()

    def test_an_added_exclusion_a_templated_route_captures_aborts_startup(
        self, excluding_app: ExcludingApp
    ) -> None:
        """A path added after mounting, such as an agent card, is verified like a mounted one."""
        app = excluding_app("/health")

        @app.get("/health")
        async def health() -> str:
            return "ok"

        @app.get("/a2a/{agent}/.well-known/agent-card.json")
        async def card(agent: str) -> str:
            return agent

        AuthExclusions(app).add(("/a2a/analyst/.well-known/agent-card.json",))

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "Authentication excludes '/a2a/analyst/.well-known/agent-card.json', but that "
                "path is served by the route '/a2a/{agent}/.well-known/agent-card.json': the "
                "exclusion would answer a business route without any credentials."
            ),
        ):
            AuthExclusions(app).verify()
