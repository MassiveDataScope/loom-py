"""How the FastAPI composition resolves its authentication: JWT claims, as set and deployed."""

from __future__ import annotations

import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from tests.unit.http.doubles import HmacConfig
from tests.unit.http.fastapi.auth.doubles import UnresolvedClaimsProject


class TestJwtClaimSettings:
    @pytest.mark.parametrize("field", ["audience", "issuer"], ids=["audience", "issuer"])
    def test_a_blank_audience_or_issuer_is_refused(
        self, field: str, hmac_config: HmacConfig
    ) -> None:
        with pytest.raises(ConfigError, match="must not be blank"):
            hmac_config(**{field: "  "})


class TestDeployedClaims:
    """The composed environment, never ``LOOM_ENV``, decides whether the app is deployed."""

    @pytest.mark.parametrize(
        "environment", ["production", "staging"], ids=["production", "staging"]
    )
    def test_claims_resolved_to_nothing_refuse_a_deployed_start(
        self, environment: str, unresolved_claims_project: UnresolvedClaimsProject
    ) -> None:
        config = unresolved_claims_project()

        with pytest.raises(ConfigError, match=r"loom\.rest\.E002"):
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
        config = unresolved_claims_project(silenced)

        app = create_app(config, environment=environment)

        assert isinstance(app, FastAPI)
