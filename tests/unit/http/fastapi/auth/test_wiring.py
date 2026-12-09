"""How the FastAPI composition resolves its authentication: deployed JWT claims."""

from __future__ import annotations

from pathlib import Path

import pytest

from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.http.fastapi.app import create_app
from loom.http.fastapi.auth.wiring import _require_deployed_jwt_claims
from loom.rest.checks import AUDIENCE_CHECK, ISSUER_CHECK
from tests.helpers.composition import NO_DOCS, ProjectFactory, signed_cursors
from tests.unit.http.doubles import HmacConfig, JwtSection


class TestResolvedClaims:
    @pytest.mark.parametrize("field", ["audience", "issuer"])
    def test_a_blank_audience_or_issuer_is_refused(
        self, field: str, hmac_config: HmacConfig
    ) -> None:
        with pytest.raises(ConfigError, match="must not be blank"):
            hmac_config(**{field: "  "})

    @pytest.mark.parametrize("environment", [Environment.PRODUCTION, Environment.STAGING])
    def test_a_claim_resolved_to_nothing_refuses_a_deployed_start(
        self, environment: Environment, hmac_config: HmacConfig
    ) -> None:
        config = hmac_config(issuer="idp")

        empty = ConfigContext.from_dict({})
        with pytest.raises(ConfigError, match=AUDIENCE_CHECK):
            _require_deployed_jwt_claims(empty, environment, config)

    def test_development_and_silencing_let_it_start(self, hmac_config: HmacConfig) -> None:
        config = hmac_config()
        _require_deployed_jwt_claims(ConfigContext.from_dict({}), Environment.DEVELOPMENT, config)

        silenced = ConfigContext.from_dict({"checks": {"silenced": [AUDIENCE_CHECK, ISSUER_CHECK]}})
        _require_deployed_jwt_claims(silenced, Environment.PRODUCTION, config)

    def test_the_composed_environment_wins_over_the_process_one(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        jwt_section: JwtSection,
        fixture_project: ProjectFactory,
    ) -> None:
        """``LOOM_ENV=development`` must not relax an app composed for production."""
        monkeypatch.setenv("LOOM_ENV", "development")
        monkeypatch.delenv("NOPE_AUD", raising=False)
        jwt = jwt_section(audience="${oc.env:NOPE_AUD,null}", issuer="idp")
        config = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}}, settings=signed_cursors(tmp_path)
        )

        with pytest.raises(ConfigError, match=AUDIENCE_CHECK):
            create_app(config, environment="production")
