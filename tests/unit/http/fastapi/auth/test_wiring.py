"""How the FastAPI composition resolves its authentication: JWT claims, as set and deployed."""

from __future__ import annotations

import re

import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from loom.http.fastapi.auth.wiring import ResolvedAuth
from tests.helpers.authenticators import RefusingAuthenticator
from tests.unit.http.doubles import HmacConfig
from tests.unit.http.fastapi.auth.doubles import UnresolvedClaimsProject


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
        [("development", ()), ("production", ("loom.rest.E002", "loom.rest.E003"))],
        ids=["development", "silenced"],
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


class TestGuard:
    def test_a_private_path_that_names_no_route_is_refused(self) -> None:
        """A path left unlocked would serve without credentials, so start-up fails."""
        auth = ResolvedAuth(RefusingAuthenticator(), jwt_config=None)

        with pytest.raises(ConfigError, match=re.escape("No route to lock at /missing.")):
            auth.lock_paths(FastAPI(), ("/missing",), is_public=False)
