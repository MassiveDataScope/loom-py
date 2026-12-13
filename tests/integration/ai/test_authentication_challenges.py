"""The authentication challenge across the HTTP surfaces served by loom."""

from itertools import product

import pytest
from fastapi.testclient import TestClient

from loom.testing import LambdaTestClient
from tests.helpers.agents import AGENT

_HEADER = 'ApiKey header="X-Subject"'
_INVALID_TOKEN = 'Bearer error="invalid_token"'
_INVALID_KEY = 'ApiKey error="invalid_key"'
_LOCKS = (
    ("rest-lock", "GET", "/ping/"),
    ("sql-lock", "POST", "/sql/analytics"),
    ("agents", "POST", f"/agents/{AGENT}/run"),
    ("a2a", "POST", f"/a2a/{AGENT}"),
    ("health", "GET", "/health"),
    ("lambda-lock", "GET", "/ping/"),
)
_ERRORS = (
    ("rest-use-case", "GET", "/challenge/use-case"),
    ("sql-use-case", "POST", "/sql/analytics"),
    ("raw-fastapi", "GET", "/raw/fastapi/401"),
    ("raw-starlette", "GET", "/raw/starlette/401"),
    ("lambda-use-case", "GET", "/challenge/use-case"),
)
_LOCK_CHALLENGES = (
    ("jwt", "missing", "Bearer"),
    ("jwt", "refused", _INVALID_TOKEN),
    ("header", "missing", _HEADER),
    ("header", "refused", _HEADER),
    ("explicit-refusal", "missing", _HEADER),
    ("explicit-refusal", "refused", _INVALID_KEY),
)
_ERROR_CHALLENGES = (
    ("jwt", "valid", "Bearer"),
    ("header", "valid", _HEADER),
    ("explicit-refusal", "valid", _HEADER),
    ("none", "valid", "Bearer"),
)


class TestAuthenticationChallenge:
    @pytest.mark.parametrize(
        ("surface", "method", "path", "mechanism", "credential", "expected"),
        [
            pytest.param(*route, *case, id=f"{route[0]}-{case[0]}-{case[1]}")
            for surfaces, challenges in ((_LOCKS, _LOCK_CHALLENGES), (_ERRORS, _ERROR_CHALLENGES))
            for route, case in product(surfaces, challenges)
        ],
    )
    def test_a_401_carries_the_effective_challenge(
        self,
        surface: str,
        method: str,
        path: str,
        mechanism: str,
        credential: str,
        expected: str,
        challenge_client: tuple[TestClient | LambdaTestClient, dict[str, str], dict[str, str]],
    ) -> None:
        client, valid, refused = challenge_client
        headers = {"missing": {}, "valid": valid, "refused": refused}[credential]

        response = client.request(method, path, headers=headers, json={"sql": "SELECT 1"})

        assert (response.status_code, response.headers.get("www-authenticate")) == (401, expected)
        if surface.endswith("use-case"):
            assert response.json()["detail"]["message"] == "Authentication required"

    @pytest.mark.parametrize(("surface", "mechanism"), [("rest-use-case", "jwt")], ids=["jwt"])
    def test_bare_invalid_credentials_from_a_use_case_uses_the_jwt_default(
        self,
        surface: str,
        mechanism: str,
        challenge_client: tuple[TestClient | LambdaTestClient, dict[str, str], dict[str, str]],
    ) -> None:
        client, valid, _ = challenge_client

        reply = client.get("/challenge/credentials", headers=valid)

        assert (
            reply.status_code,
            reply.headers.get("www-authenticate"),
            reply.json()["detail"]["message"],
        ) == (401, "Bearer", "The credentials presented were refused.")

    @pytest.mark.parametrize(
        ("surface", "mechanism"), [("rest-use-case", "header")], ids=["header"]
    )
    def test_step_up_keeps_the_bearer_challenge(
        self,
        surface: str,
        mechanism: str,
        challenge_client: tuple[TestClient | LambdaTestClient, dict[str, str], dict[str, str]],
    ) -> None:
        client, valid, _ = challenge_client

        reply = client.get("/challenge/step-up", headers=valid)

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (
            401,
            'Bearer error="insufficient_user_authentication", error_description="Step up.", '
            'max_age="300", acr_values="urn:mfa"',
        )

    @pytest.mark.parametrize("surface", ["fastapi", "starlette"])
    @pytest.mark.parametrize("mechanism", ["header"])
    @pytest.mark.parametrize("header", ["WWW-Authenticate", "wWw-AuThEnTiCaTe"])
    def test_an_explicit_challenge_keeps_its_value(
        self,
        surface: str,
        mechanism: str,
        header: str,
        challenge_client: tuple[TestClient | LambdaTestClient, dict[str, str], dict[str, str]],
    ) -> None:
        client, _, _ = challenge_client

        reply = client.get(f"/raw/{surface}/401", params={"header": header})

        assert reply.headers.get_list("www-authenticate") == ["Basic"]

    @pytest.mark.parametrize("surface", ["fastapi", "starlette"])
    @pytest.mark.parametrize("mechanism", ["header"])
    @pytest.mark.parametrize("status", [403, 503], ids=["forbidden", "unavailable"])
    def test_non_401_errors_receive_no_challenge(
        self,
        surface: str,
        mechanism: str,
        status: int,
        challenge_client: tuple[TestClient | LambdaTestClient, dict[str, str], dict[str, str]],
    ) -> None:
        client, _, _ = challenge_client

        reply = client.get(f"/raw/{surface}/{status}")

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (status, None)
