"""How the FastAPI composition resolves its authentication: JWT claims, as set and deployed."""

from __future__ import annotations

import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from loom.rest.checks import AUDIENCE_CHECK, ISSUER_CHECK
from tests.unit.http.doubles import HmacConfig
from tests.unit.http.fastapi.auth.doubles import UnresolvedAudienceProject


class TestJwtClaimSettings:
    @pytest.mark.parametrize("field", ["audience", "issuer"])
    def test_a_blank_audience_or_issuer_is_refused(
        self, field: str, hmac_config: HmacConfig
    ) -> None:
        with pytest.raises(ConfigError, match="must not be blank"):
            hmac_config(**{field: "  "})


class TestDeployedClaims:
    """The composed environment, never ``LOOM_ENV``, decides whether the app is deployed."""

    @pytest.mark.parametrize("environment", ["production", "staging"])
    def test_an_audience_resolved_to_nothing_refuses_a_deployed_start(
        self, environment: str, unresolved_audience_project: UnresolvedAudienceProject
    ) -> None:
        config = unresolved_audience_project()

        with pytest.raises(ConfigError, match=AUDIENCE_CHECK):
            create_app(config, environment=environment)

    @pytest.mark.parametrize(
        ("environment", "silenced"),
        [("development", ()), ("production", (AUDIENCE_CHECK, ISSUER_CHECK))],
        ids=["development", "silenced"],
    )
    def test_an_audience_resolved_to_nothing_starts_where_no_check_applies(
        self,
        environment: str,
        silenced: tuple[str, ...],
        unresolved_audience_project: UnresolvedAudienceProject,
    ) -> None:
        config = unresolved_audience_project(silenced)

        app = create_app(config, environment=environment)

        assert isinstance(app, FastAPI)
