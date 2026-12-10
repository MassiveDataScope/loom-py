"""The paths one application serves without credentials: opened, then verified and closed."""

from __future__ import annotations

import re
from collections.abc import Callable

import pytest
from fastapi import FastAPI
from starlette.responses import PlainTextResponse
from starlette.routing import Mount, Route

from loom.core.config.errors import ConfigError
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.exclusions import AuthExclusions
from tests.helpers.authenticators import FOREIGN_EXCLUSIONS_REFUSAL
from tests.unit.http.fastapi.auth.doubles import (
    CARD_PATH,
    METRICS_PATH,
    ExtendedAuthentication,
)


class TestAuthExclusions:
    @pytest.mark.parametrize(
        ("configured", "expected"),
        [(None, ["/health", CARD_PATH]), (("/docs",), ["/docs", CARD_PATH])],
        ids=["default", "explicit"],
    )
    def test_opened_paths_follow_the_operator_list(
        self, configured: tuple[str, ...] | None, expected: list[str]
    ) -> None:
        exclusions = AuthExclusions(configured)
        exclusions.open_by_default("/health")
        exclusions.open(CARD_PATH)

        paths = list(exclusions)

        assert paths == expected

    @pytest.mark.parametrize(
        "opening",
        [AuthExclusions.open, AuthExclusions.open_by_default],
        ids=["open", "open-by-default"],
    )
    def test_nothing_opens_after_verify(
        self,
        exclusions: AuthExclusions,
        guarded_app: FastAPI,
        opening: Callable[[AuthExclusions, str], None],
    ) -> None:
        exclusions.verify(guarded_app)

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "Authentication exclusions are closed once verified: "
                f"[{CARD_PATH!r}] can no longer be served without credentials."
            ),
        ):
            opening(exclusions, CARD_PATH)

    @pytest.mark.parametrize(
        "authentication_class",
        [AuthenticationMiddleware, ExtendedAuthentication],
        ids=["mounted", "subclass"],
    )
    def test_a_middleware_given_another_list_aborts_startup(
        self, exclusions: AuthExclusions, copied_list_app: FastAPI
    ) -> None:
        """An equal tuple is still a copy: the object verified is not the one served."""
        with pytest.raises(ConfigError, match=f"^{re.escape(FOREIGN_EXCLUSIONS_REFUSAL)}$"):
            exclusions.verify(copied_list_app)

    def test_exclusions_without_a_middleware_abort_startup(
        self, exclusions: AuthExclusions, unguarded_app: FastAPI
    ) -> None:
        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "No 'AuthenticationMiddleware' is mounted on the application, so ['/metrics'] "
                "cannot be excluded from authentication. Mount it through create_app() "
                "before adding exclusions."
            )
            + "$",
        ):
            exclusions.verify(unguarded_app)

    def test_verifying_after_the_stack_is_built_aborts_startup(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        guarded_app.middleware_stack = guarded_app.build_middleware_stack()

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "Authentication exclusions must be verified before the ASGI middleware "
                "stack is built: the authentication middleware has already copied them."
            ),
        ):
            exclusions.verify(guarded_app)

    def test_an_exclusion_a_templated_route_captures_aborts_startup(
        self, exclusions: AuthExclusions, tenant_route_app: FastAPI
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
            exclusions.verify(tenant_route_app)

    def test_a_templated_route_of_another_method_captures_the_exclusion(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        """The middleware excludes a path for every method, so a partial match captures it."""

        @guarded_app.post("/{tenant}")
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
            exclusions.verify(guarded_app)

    @pytest.mark.parametrize(
        ("second_route", "declared"),
        [
            (
                Route(METRICS_PATH, PlainTextResponse("ok"), methods=["POST"], name="ingest"),
                "'ingest' (POST)",
            ),
            (
                Mount(METRICS_PATH, app=PlainTextResponse("ok"), name="exporter"),
                "'exporter' (every method)",
            ),
        ],
        ids=["route", "mount"],
    )
    def test_an_exclusion_two_literal_routes_declare_aborts_startup(
        self, declared: str, exclusions: AuthExclusions, shared_literal_app: FastAPI
    ) -> None:
        """The middleware excludes a path for every method, so it opens every route declaring it."""
        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "Authentication excludes '/metrics', but 2 routes declare that path: "
                f"'scrape' (GET), {declared}: the exclusion would answer every one of "
                "them without any credentials. Remove it from 'exclude_paths', or declare "
                "the other routes under another path."
            )
            + "$",
        ):
            exclusions.verify(shared_literal_app)

    def test_an_exclusion_matching_only_its_own_literal_route_is_accepted(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        """A real metrics endpoint is exactly what exclusions are for; no raise is the claim."""

        @guarded_app.get(METRICS_PATH)
        async def metrics() -> str:
            return "ok"

        exclusions.verify(guarded_app)

    def test_an_exclusion_matching_no_route_is_accepted(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        """Excluding a path nothing serves is useless but not dangerous; no raise is the claim."""
        exclusions.verify(guarded_app)

    def test_an_opened_card_a_templated_route_captures_aborts_startup(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        """A path opened after mounting, such as an agent card, is verified like a listed one."""

        @guarded_app.get("/a2a/{agent}/.well-known/agent-card.json")
        async def card(agent: str) -> str:
            return agent

        exclusions.open(CARD_PATH)

        with pytest.raises(
            ConfigError,
            match=re.escape(
                f"Authentication excludes {CARD_PATH!r}, but that path is served by the route "
                "'/a2a/{agent}/.well-known/agent-card.json': the exclusion would answer a "
                "business route without any credentials."
            ),
        ):
            exclusions.verify(guarded_app)
