"""How the FastAPI composition resolves its authentication: JWT claims, as set and deployed."""

from __future__ import annotations

import re
from collections.abc import Callable

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.config.errors import ConfigError
from loom.core.di.container import LoomContainer
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import RestAuthConfig
from loom.http.fastapi._auth.wiring import ResolvedAuth
from loom.http.fastapi.app import create_app
from loom.testing import make
from tests.helpers.authenticators import HeaderAuthenticator, RefusingAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory, SignedCursors
from tests.unit.http.doubles import DeclaredJwt, HmacConfig, JwtSection
from tests.unit.http.fastapi.auth.doubles import CustomRoute, UnresolvedClaimsProject


class TestJwtClaimSettings:
    @pytest.mark.parametrize("field", ["audience", "issuer"], ids=["audience", "issuer"])
    def test_a_blank_audience_or_issuer_is_refused(
        self, field: str, hmac_config: HmacConfig
    ) -> None:
        with pytest.raises(
            ConfigError, match=re.escape(f"JWT auth {field!r} must not be blank when set.")
        ):
            hmac_config(**{field: "  "})


class TestDeployedClaims:
    """The composed environment, never ``LOOM_ENV``, decides whether the app is deployed."""

    @pytest.mark.parametrize(
        ("checks", "sections", "message"),
        [
            ({"unknown": True}, {"sql": []}, "Config section 'sql' failed validation"),
            (
                {"silenced": ["E001"], "modules": ["missing_checks_module"]},
                {},
                "checks.modules entry 'missing_checks_module' cannot be imported",
            ),
        ],
        ids=["sql-before-checks", "module-before-silenced"],
    )
    def test_deployed_startup_reports_planning_and_deploy_errors_in_order(
        self,
        fixture_project: ProjectFactory,
        declared_jwt: DeclaredJwt,
        checks: dict[str, object],
        sections: dict[str, object],
        message: str,
    ) -> None:
        jwt = declared_jwt.section(audience="orders-api", issuer="orders-idp")
        path = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}},
            sections={**sections, "checks": checks, "secrets": declared_jwt.secrets},
        )

        with pytest.raises(ConfigError, match=re.escape(message)):
            create_app(path, environment="production")

    def test_local_does_not_read_written_checks(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        jwt = jwt_section(audience="orders-api", issuer="orders-idp")
        path = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}},
            settings={"cursors": None},
            sections={"checks": {"unknown": True}},
        )

        assert isinstance(create_app(path, environment="local"), FastAPI)

    @pytest.mark.parametrize(
        ("environment", "claim", "check"),
        [("production", "audience", "loom.rest.E002"), ("staging", "issuer", "loom.rest.E003")],
        ids=["audience", "issuer"],
    )
    def test_a_claim_resolved_to_nothing_refuses_a_deployed_start(
        self,
        environment: str,
        claim: str,
        check: str,
        unresolved_claims_project: UnresolvedClaimsProject,
    ) -> None:
        config = unresolved_claims_project(unresolved=(claim,))

        with pytest.raises(ConfigError, match=re.escape(f"{check}: 'jwt.{claim}' resolved")):
            create_app(config, environment=environment)

    @pytest.mark.parametrize(
        ("environment", "silenced"),
        [("local", ()), ("production", ("loom.rest.E002", "loom.rest.E003"))],
        ids=["local", "silenced"],
    )
    def test_claims_resolved_to_nothing_start_where_no_check_applies(
        self,
        environment: str,
        silenced: tuple[str, ...],
        unresolved_claims_project: UnresolvedClaimsProject,
    ) -> None:
        """Composing without a raise is the claim."""
        config = unresolved_claims_project(silenced)

        app = create_app(config, environment=environment)

        assert isinstance(app, FastAPI)


class TestCustomRoutes:
    """A route loom did not mount, in an application that authenticates."""

    @pytest.mark.parametrize(
        "add",
        [
            CustomRoute.route,
            CustomRoute.router,
            CustomRoute.prefixed_router,
            CustomRoute.mount,
            CustomRoute.websocket,
        ],
        ids=["route", "router", "prefixed-router", "mount", "websocket"],
    )
    def test_an_undeclared_one_refuses_a_deployed_start(
        self, add: Callable[[FastAPI], None], unresolved_claims_project: UnresolvedClaimsProject
    ) -> None:
        app = create_app(unresolved_claims_project(unresolved=()), environment="production")
        add(app)

        with (
            pytest.raises(ConfigError, match=r"loom\.rest\.E006: .* added by hand at /reports, so"),
            TestClient(app),
        ):
            pass

    @pytest.mark.parametrize(
        ("environment", "declared", "silenced"),
        [
            ("production", ("/reports",), ()),
            ("production", (), ("loom.rest.E006",)),
            ("local", (), ()),
        ],
        ids=["declared", "silenced", "local"],
    )
    def test_one_is_served_where_the_check_does_not_apply(
        self,
        environment: str,
        declared: tuple[str, ...],
        silenced: tuple[str, ...],
        unresolved_claims_project: UnresolvedClaimsProject,
    ) -> None:
        config = unresolved_claims_project(silenced, (), declared)
        app = create_app(config, environment=environment)
        CustomRoute.route(app)

        with TestClient(app) as client:
            assert client.get("/reports").json() == "report"

    def test_one_is_served_by_an_application_that_authenticates_no_one(
        self, fixture_project: ProjectFactory, signed_cursors: SignedCursors
    ) -> None:
        config = fixture_project(
            rest=NO_DOCS,
            settings=signed_cursors.settings,
            sections={
                "secrets": signed_cursors.secrets,
                "checks": {"silenced": ["loom.rest.E001"]},
            },
        )
        app = create_app(config, environment="production")
        CustomRoute.route(app)

        with TestClient(app) as client:
            assert client.get("/reports").json() == "report"

    def test_the_routes_loom_mounts_need_no_declaration(
        self, unresolved_claims_project: UnresolvedClaimsProject
    ) -> None:
        app = create_app(unresolved_claims_project(unresolved=()), environment="production")

        with TestClient(app) as client:
            assert client.get("/health").status_code == 200


class TestBoundAuthenticator:
    def test_a_per_execution_binding_is_refused_without_construction(self) -> None:
        constructed: list[HeaderAuthenticator] = []

        def construct() -> HeaderAuthenticator:
            binding = HeaderAuthenticator()
            constructed.append(binding)
            return binding

        container = LoomContainer()
        container.register(Authenticator, construct)
        container.seal()
        auth = make(RestAuthConfig, custom=True)

        with pytest.raises(ConfigError, match="bound per execution"):
            ResolvedAuth.from_config(auth, container)

        assert constructed == []


class TestGuard:
    def test_a_private_path_that_names_no_route_is_refused(self) -> None:
        """A path left unlocked would serve without credentials, so start-up fails."""
        auth = make(ResolvedAuth, authenticator=RefusingAuthenticator(), jwt_config=None)

        with pytest.raises(ConfigError, match=re.escape("No route to lock at /missing.")):
            auth.lock_paths(FastAPI(), ("/missing",), is_public=False)
