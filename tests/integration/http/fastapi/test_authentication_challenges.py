"""Authentication challenges across the HTTP surfaces served by loom."""

from itertools import product
from typing import Literal

import pytest
from fastapi.testclient import TestClient

from loom.testing import LambdaTestClient
from tests.helpers.challenge_cases import ChallengeCase

_AUTHENTICATED = ("jwt", "header", "explicit-refusal")
_MECHANISMS = (*_AUTHENTICATED, "none")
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
        ("transport", "method", "path", "mechanism"),
        [
            pytest.param(transport, method, path, mechanism, id=f"{surface}-{mechanism}")
            for (transport, method, path, surface), mechanism in product(_LOCKS, _AUTHENTICATED)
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
        ("transport", "method", "path", "mechanism", "message"),
        [
            pytest.param(
                transport,
                method,
                path,
                mechanism,
                "Authentication required",
                id=f"{surface}-{mechanism}",
            )
            for (transport, method, path, surface), mechanism in product(_ERRORS, _MECHANISMS)
        ]
        + [
            pytest.param(
                "fastapi",
                "GET",
                "/challenge/credentials",
                "jwt",
                "The credentials presented were refused.",
                id="bare-invalid-credentials-jwt",
            ),
        ],
    )
    def test_route_errors_use_the_default_challenge(
        self,
        challenge_client: TestClient | LambdaTestClient,
        challenge_case: ChallengeCase,
        method: str,
        path: str,
        message: str,
    ) -> None:

        reply = challenge_client.request(
            method, path, headers=challenge_case.valid, json={"sql": "SELECT 1"}
        )

        assert (
            reply.status_code,
            reply.headers.get("www-authenticate"),
            reply.json()["detail"]["message"],
        ) == (401, challenge_case.default_challenge, message)

    @pytest.mark.parametrize("surface", _RAW, ids=_RAW)
    @pytest.mark.parametrize("mechanism", _MECHANISMS, ids=_MECHANISMS)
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
