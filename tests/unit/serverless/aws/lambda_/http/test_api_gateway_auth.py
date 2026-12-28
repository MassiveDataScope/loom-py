"""``app.rest.auth.api_gateway``: Lambda trusts the event's claims, and only Lambda serves it."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from loom.core.config import ConfigError
from loom.http.fastapi.app import create_app
from loom.testing import LambdaTestClient
from loom.testing.gateway import api_gateway_event
from tests.unit.serverless.aws.lambda_.http._clients import LambdaProject
from tests.unit.serverless.aws.lambda_.http._contract_app import (
    AUDIENCE,
    ISSUER,
    bearer,
    bearer_of,
)
from tests.unit.serverless.aws.lambda_.http.doubles import ServeBehindAuthorizer

type BuildEvent = Callable[[dict[str, str]], dict[str, Any]]

_CLAIMS = {"iss": ISSUER, "aud": AUDIENCE, "person_id": "person-7", "role": "buyer"}


def _rest_api_event(headers: dict[str, str]) -> dict[str, Any]:
    """A REST API event whose Lambda authorizer named one of its context keys ``jwt``."""
    event = api_gateway_event("GET", "/items/12", "", headers, b"", "v1")
    event["requestContext"]["authorizer"] = {"principalId": "alice", "jwt": "verified"}
    return event


def _edge_event(headers: dict[str, str]) -> dict[str, Any]:
    """A Lambda@Edge event, which has no ``requestContext``."""
    request = {
        "method": "GET",
        "uri": "/items/12",
        "querystring": "",
        "clientIp": "127.0.0.1",
        "headers": {name: [{"key": name, "value": value}] for name, value in headers.items()},
    }
    return {"Records": [{"cf": {"request": request}}]}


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

    def test_a_test_states_the_caller_without_the_claims(self, gateway_config: str) -> None:
        with LambdaTestClient(gateway_config, environment="local") as client:
            replies = [
                client.get("/ops/admin"),
                client.as_caller("person-7").get("/ops/admin"),
                client.as_caller("person-7", roles=["admin"]).get("/ops/admin"),
            ]

        assert [reply.status_code for reply in replies] == [401, 403, 200]

    @pytest.mark.parametrize(
        ("event", "status_key"),
        [(_rest_api_event, "statusCode"), (_edge_event, "status")],
        ids=["rest-api", "edge"],
    )
    def test_an_event_of_another_format_is_still_served(
        self, event: BuildEvent, status_key: str, lambda_project: LambdaProject
    ) -> None:
        reply = lambda_project.handler(event(bearer("alice")), None)

        assert reply[status_key] == 200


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

        with TestClient(create_app(gateway_config, str(overlay), environment="local")) as client:
            reply = client.post("/ops/whoami", headers=bearer_of(_CLAIMS))

        assert reply.json() == {"subject": "person-7"}
