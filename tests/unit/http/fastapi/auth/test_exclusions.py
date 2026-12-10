"""The paths one application serves without credentials: opened, then verified and closed."""

from __future__ import annotations

import re
from collections.abc import Callable

import pytest
from fastapi import FastAPI
from starlette.responses import PlainTextResponse
from starlette.routing import Host, Mount, Route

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
                "stack is built: the authentication middleware already serves requests "
                "with them."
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

    def test_a_public_template_admitting_a_private_route_aborts_startup(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        @guarded_app.get("/products/export")
        async def export() -> str:
            return "csv"

        exclusions.open_route("GET", "/products/{product_id}")

        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "Public route (GET, '/products/{product_id}') admits the path of the private "
                "route (GET, '/products/export'): a request for it would pass authentication "
                "without credentials. Declare the private route under a path the template "
                "cannot match, or declare it public."
            )
            + "$",
        ):
            exclusions.verify(guarded_app)

    def test_a_public_literal_route_another_route_answers_aborts_startup(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        """Starlette serves the first route declared, so the public one may not answer."""

        @guarded_app.get("/featured", name="private_featured")
        async def private_featured() -> str:
            return "private"

        @guarded_app.get("/featured", name="public_featured")
        async def public_featured() -> str:
            return "public"

        exclusions.open_route("GET", "/featured")

        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "Route (GET, '/featured') is public, but 2 routes answer it: "
                "'private_featured', 'public_featured': every one of them would be served "
                "without credentials. Declare the other routes under another path."
            )
            + "$",
        ):
            exclusions.verify(guarded_app)

    def test_a_route_without_a_path_aborts_startup_while_anything_is_opened(
        self, exclusions: AuthExclusions, guarded_app: FastAPI
    ) -> None:
        guarded_app.router.routes.append(Host("api.example", app=PlainTextResponse("ok")))

        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "The application mounts Host 'api.example', a route without a path that can "
                "answer any request, while some requests are served without credentials: it "
                "would answer them without credentials too. Mount it under a path, or serve "
                "every request with credentials."
            )
            + "$",
        ):
            exclusions.verify(guarded_app)

    def test_an_endpoint_a_public_template_admits_is_refused(
        self, exclusions: AuthExclusions
    ) -> None:
        exclusions.open_route("POST", "/query/{name}")

        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "SQL connection 'analytics': the endpoint (POST, '/query/analytics') is admitted "
                "by the public route (POST, '/query/{name}'), which would serve it without "
                "authentication. Declare that route under a path that cannot match the endpoint."
            )
            + "$",
        ):
            exclusions.refuse("SQL connection 'analytics'", "POST", "/query/analytics")

    def test_a_public_route_admits_its_own_method_only(self, exclusions: AuthExclusions) -> None:
        """The route's own lock hides this over HTTP; a route without one would not."""
        exclusions.open_route("GET", "/products/{product_id}")

        admitted = [exclusions.admits(method, "/products/7") for method in ("GET", "DELETE")]

        assert admitted == [True, False]
