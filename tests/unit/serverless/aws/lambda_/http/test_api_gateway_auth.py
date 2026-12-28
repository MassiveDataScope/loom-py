"""``app.rest.auth.api_gateway``: Lambda trusts the event's claims, and only Lambda serves it."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from fastapi import FastAPI

from loom.core.config import ConfigError
from loom.http.fastapi.app import create_app
from tests.unit.serverless.aws.lambda_.http._contract_app import bearer
from tests.unit.serverless.aws.lambda_.http.doubles import ServeBehindAuthorizer


class TestApiGatewayAuth:
    @pytest.mark.parametrize(
        ("role", "status"), [("admin", 200), ("buyer", 403)], ids=["holds-role", "lacks-role"]
    )
    def test_the_role_of_the_verified_claims_opens_the_route(
        self, role: str, status: int, behind_authorizer: ServeBehindAuthorizer
    ) -> None:
        call = behind_authorizer({"role": role})

        assert call("GET", "/ops/admin").status == status

    def test_the_configured_claim_names_the_caller(
        self, behind_authorizer: ServeBehindAuthorizer
    ) -> None:
        reply = behind_authorizer({"person_id": "person-7"})("POST", "/ops/whoami")

        assert json.loads(reply.body) == {"subject": "person-7"}

    def test_a_token_no_authorizer_verified_is_refused(
        self, behind_authorizer: ServeBehindAuthorizer
    ) -> None:
        call = behind_authorizer(None)

        reply = call("POST", "/ops/whoami", headers=bearer("alice", "admin"))

        assert (reply.status, reply.headers["www-authenticate"]) == (401, "Bearer")


class TestOutsideLambda:
    def test_a_server_refuses_to_start(self, gateway_config: str) -> None:
        with pytest.raises(ConfigError, match=r"app\.rest\.auth\.api_gateway' reads the claims"):
            create_app(gateway_config, environment="local")

    def test_a_local_overlay_replaces_it_with_a_jwt_secret(
        self, gateway_config: str, tmp_path: Path
    ) -> None:
        jwt = {
            "secret": "${secrets:jwt}",
            "algorithms": ["HS256"],
            "audience": "local",
            "issuer": "local",
            "subject_claim": "person_id",
            "roles_claim": "role",
        }
        overlay = tmp_path / "local.yaml"
        overlay.write_text(
            yaml.safe_dump({"app": {"rest": {"auth": {"api_gateway": None, "jwt": jwt}}}})
        )

        app = create_app(gateway_config, str(overlay), environment="local")

        assert isinstance(app, FastAPI)
