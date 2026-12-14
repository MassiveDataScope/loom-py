"""Authentication challenges across the HTTP surfaces served by loom."""

from itertools import product
from typing import Literal

import pytest
from fastapi.testclient import TestClient

from loom.testing import LambdaTestClient, make
from tests.helpers.challenge_cases import ChallengeCase

_JWT = ChallengeCase.jwt()
_HEADER = ChallengeCase.header()
_AUTHENTICATED = {
    "jwt": _JWT,
    "header": _HEADER,
    "explicit-refusal": ChallengeCase.header('ApiKey error="invalid_key"'),
}
_MECHANISMS = {
    **_AUTHENTICATED,
    "none": make(ChallengeCase, authenticator=None, valid={}, refused={}),
}
_FASTAPI_HEADER = pytest.mark.parametrize(
    ("transport", "challenge_case"), [pytest.param("fastapi", _HEADER)]
)
_LOCKS = (
    ("fastapi", "GET", "/ping/", "rest-lock"),
    ("fastapi", "POST", "/sql/analytics", "sql-lock"),
    ("fastapi", "GET", "/health", "health"),
    ("lambda", "GET", "/ping/", "lambda-lock"),
)
_ERRORS = (
    ("fastapi", "GET", "/challenge/use-case", "rest"),
    ("fastapi", "POST", "/sql/analytics", "sql"),
    ("lambda", "GET", "/challenge/use-case", "lambda"),
)
_RAW = ("fastapi", "starlette")


class TestAuthenticationChallenge:
    @pytest.mark.parametrize("kind", ["missing", "refused"], ids=["missing", "refused"])
    @pytest.mark.parametrize(
        ("transport", "method", "path", "challenge_case"),
        [
            pytest.param(transport, method, path, case, id=f"{surface}-{mechanism}")
            for (transport, method, path, surface), (mechanism, case) in product(
                _LOCKS, _AUTHENTICATED.items()
            )
        ],
    )
    def test_locked_routes_challenge_missing_and_refused_credentials(
        self,
        challenge_client: TestClient | LambdaTestClient,
        challenge_case: ChallengeCase,
        method: str,
        path: str,
        kind: Literal["missing", "refused"],
    ) -> None:
        headers, expected = challenge_case.attempt(kind)

        reply = challenge_client.request(method, path, headers=headers)

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (401, expected)

    @pytest.mark.parametrize(
        ("transport", "method", "path", "challenge_case"),
        [
            pytest.param(transport, method, path, case, id=f"{surface}-{mechanism}")
            for (transport, method, path, surface), (mechanism, case) in product(
                _ERRORS, _MECHANISMS.items()
            )
        ],
    )
    def test_route_errors_use_the_default_challenge(
        self,
        challenge_client: TestClient | LambdaTestClient,
        challenge_case: ChallengeCase,
        method: str,
        path: str,
    ) -> None:
        reply = challenge_client.request(
            method, path, headers=challenge_case.valid, json={"sql": "SELECT 1"}
        )

        assert (
            reply.status_code,
            reply.headers.get("www-authenticate"),
            reply.json()["detail"]["message"],
        ) == (401, challenge_case.default_challenge, "Authentication required")

    @pytest.mark.parametrize(
        ("transport", "challenge_case"), [pytest.param("fastapi", _JWT, id="jwt")]
    )
    def test_bare_invalid_credentials_use_the_default_challenge(
        self, challenge_client: TestClient | LambdaTestClient
    ) -> None:
        reply = challenge_client.get("/challenge/credentials", headers=_JWT.valid)

        assert (
            reply.status_code,
            reply.headers.get("www-authenticate"),
            reply.json()["detail"]["message"],
        ) == (401, "Bearer", "The credentials presented were refused.")

    @pytest.mark.parametrize("surface", _RAW, ids=_RAW)
    @pytest.mark.parametrize(
        ("transport", "challenge_case"),
        [pytest.param("fastapi", case, id=name) for name, case in _MECHANISMS.items()],
    )
    def test_raw_401_errors_use_the_default_challenge(
        self,
        challenge_client: TestClient | LambdaTestClient,
        challenge_case: ChallengeCase,
        surface: str,
    ) -> None:
        reply = challenge_client.get(f"/raw/{surface}/401", headers=challenge_case.valid)

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (
            401,
            challenge_case.default_challenge,
        )

    @_FASTAPI_HEADER
    def test_step_up_keeps_the_bearer_challenge(
        self,
        challenge_client: TestClient | LambdaTestClient,
        challenge_case: ChallengeCase,
    ) -> None:
        reply = challenge_client.get("/challenge/step-up", headers=challenge_case.valid)

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (
            401,
            'Bearer error="insufficient_user_authentication", error_description="Step up.", '
            'max_age="300", acr_values="urn:mfa"',
        )

    @pytest.mark.parametrize("surface", _RAW, ids=_RAW)
    @pytest.mark.parametrize(
        ("status", "header", "expected"),
        [
            pytest.param(401, "WWW-Authenticate", ["Basic"], id="standard"),
            pytest.param(401, "wWw-AuThEnTiCaTe", ["Basic"], id="mixed"),
            pytest.param(403, "", [], id="forbidden"),
            pytest.param(503, "", [], id="unavailable"),
        ],
    )
    @_FASTAPI_HEADER
    def test_raw_errors_keep_only_the_explicit_challenge(
        self,
        challenge_client: TestClient | LambdaTestClient,
        surface: str,
        status: int,
        header: str,
        expected: list[str],
    ) -> None:
        reply = challenge_client.get(f"/raw/{surface}/{status}", params={"header": header})

        assert (reply.status_code, reply.headers.get_list("www-authenticate")) == (
            status,
            expected,
        )
