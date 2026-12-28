"""``app.rest.auth.api_gateway``: Lambda trusts the event's claims, and only Lambda serves it."""

from __future__ import annotations

import time
from pathlib import Path

import jwt
import pytest
import yaml
from fastapi.testclient import TestClient

from loom.core.config import ConfigError
from loom.http.fastapi.app import create_app
from tests.unit.serverless.aws.lambda_.http._clients import LambdaProject
from tests.unit.serverless.aws.lambda_.http._contract_app import AUDIENCE, ISSUER, SECRET, bearer
from tests.unit.serverless.aws.lambda_.http.doubles import ServeBehindAuthorizer

_CLAIMS = {"iss": ISSUER, "aud": AUDIENCE, "person_id": "person-7", "role": "buyer"}


class TestApiGatewayAuth:
    @pytest.mark.parametrize(
        ("role", "status"), [("admin", 200), ("buyer", 403)], ids=["holds-role", "lacks-role"]
    )
    def test_the_role_of_the_verified_claims_opens_the_route(
        self, role: str, status: int, behind_authorizer: ServeBehindAuthorizer
    ) -> None:
        call = behind_authorizer({"jwt": {"claims": {**_CLAIMS, "role": role}, "scopes": None}})

        assert call("GET", "/ops/admin").status == status

    def test_the_configured_claim_names_the_caller(
        self, behind_authorizer: ServeBehindAuthorizer
    ) -> None:
        call = behind_authorizer({"jwt": {"claims": _CLAIMS, "scopes": None}})

        assert call("POST", "/ops/whoami").json() == {"subject": "person-7"}

    @pytest.mark.parametrize(
        "authorizer",
        [None, {"lambda": _CLAIMS}, {"iam": {"userId": "person-7"}}, {"claims": _CLAIMS}],
        ids=["none", "lambda", "iam", "rest-api"],
    )
    def test_a_token_no_jwt_authorizer_verified_is_refused(
        self, authorizer: dict[str, object] | None, behind_authorizer: ServeBehindAuthorizer
    ) -> None:
        call = behind_authorizer(authorizer)

        reply = call("POST", "/ops/whoami", headers=bearer("alice", "admin"))

        assert (reply.status, reply.headers["www-authenticate"]) == (401, "Bearer")

    def test_an_event_without_a_request_context_is_still_served(
        self, lambda_project: LambdaProject
    ) -> None:
        """A Lambda@Edge event has none, whatever mechanism the service uses."""
        token = bearer("alice")["authorization"]
        request = {
            "method": "GET",
            "uri": "/items/12",
            "querystring": "",
            "clientIp": "127.0.0.1",
            "headers": {"authorization": [{"key": "Authorization", "value": token}]},
        }

        reply = lambda_project.handler({"Records": [{"cf": {"request": request}}]}, None)

        assert reply["status"] == 200


class TestOutsideLambda:
    def test_a_server_refuses_to_start(self, gateway_config: str) -> None:
        with pytest.raises(ConfigError, match=r"app\.rest\.auth\.api_gateway' reads the claims"):
            create_app(gateway_config, environment="local")

    def test_a_local_overlay_serves_the_same_caller_with_a_jwt_secret(
        self, gateway_config: str, tmp_path: Path
    ) -> None:
        verifier = {
            "secret": "${secrets:jwt}",
            "algorithms": ["HS256"],
            "audience": AUDIENCE,
            "issuer": ISSUER,
            "subject_claim": "person_id",
            "roles_claim": "role",
        }
        overlay = tmp_path / "local.yaml"
        overlay.write_text(
            yaml.safe_dump({"app": {"rest": {"auth": {"api_gateway": None, "jwt": verifier}}}})
        )
        token = jwt.encode({**_CLAIMS, "exp": int(time.time()) + 600}, SECRET, algorithm="HS256")

        with TestClient(create_app(gateway_config, str(overlay), environment="local")) as client:
            reply = client.post("/ops/whoami", headers={"authorization": f"Bearer {token}"})

        assert reply.json() == {"subject": "person-7"}
