"""Authentication challenges across the HTTP surfaces served by loom."""

from itertools import product

import pytest
from fastapi.testclient import TestClient

from loom.testing import LambdaTestClient
from tests.helpers.agents import AGENT
from tests.helpers.challenge_cases import ChallengeCase

_AUTHENTICATED = ("jwt", "header", "explicit-refusal")
_MECHANISMS = (*_AUTHENTICATED, "none")
_LOCKS = (
    ("fastapi", "GET", "/ping/", "rest-lock"),
    ("fastapi", "POST", "/sql/analytics", "sql-lock"),
    ("fastapi", "POST", f"/agents/{AGENT}/run", "agents"),
    ("fastapi", "POST", f"/a2a/{AGENT}", "a2a"),
    ("fastapi", "GET", "/health", "health"),
    ("lambda", "GET", "/ping/", "lambda-lock"),
)
_ERRORS = (
    ("fastapi", "GET", "/challenge/use-case", "rest"),
    ("fastapi", "POST", "/sql/analytics", "sql"),
    ("lambda", "GET", "/challenge/use-case", "lambda"),
)
_RAW = ("fastapi", "starlette")
Clients = dict[tuple[str, str], TestClient | LambdaTestClient]


class TestAuthenticationChallenge:
    @pytest.mark.parametrize("refused", [False, True], ids=["missing", "refused"])
    @pytest.mark.parametrize(
        ("transport", "method", "path", "mechanism"),
        [
            pytest.param(transport, method, path, mechanism, id=f"{surface}-{mechanism}")
            for (transport, method, path, surface), mechanism in product(_LOCKS, _AUTHENTICATED)
        ],
    )
    def test_locked_routes_challenge_missing_and_refused_credentials(
        self,
        challenge_clients: Clients,
        challenge_cases: dict[str, ChallengeCase],
        transport: str,
        method: str,
        path: str,
        mechanism: str,
        refused: bool,
    ) -> None:
        case = challenge_cases[mechanism]
        headers, expected = (
            (case.refused, case.refusal_challenge) if refused else ({}, case.default_challenge)
        )

        reply = challenge_clients[transport, mechanism].request(method, path, headers=headers)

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
        challenge_clients: Clients,
        challenge_cases: dict[str, ChallengeCase],
        transport: str,
        method: str,
        path: str,
        mechanism: str,
        message: str,
    ) -> None:
        case = challenge_cases[mechanism]

        reply = challenge_clients[transport, mechanism].request(
            method, path, headers=case.valid, json={"sql": "SELECT 1"}
        )

        assert (
            reply.status_code,
            reply.headers.get("www-authenticate"),
            reply.json()["detail"]["message"],
        ) == (401, case.default_challenge, message)

    @pytest.mark.parametrize("surface", _RAW, ids=_RAW)
    @pytest.mark.parametrize("mechanism", _MECHANISMS, ids=_MECHANISMS)
    def test_raw_401_errors_use_the_default_challenge(
        self,
        challenge_clients: Clients,
        challenge_cases: dict[str, ChallengeCase],
        surface: str,
        mechanism: str,
    ) -> None:
        case = challenge_cases[mechanism]

        reply = challenge_clients["fastapi", mechanism].get(
            f"/raw/{surface}/401", headers=case.valid
        )

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (
            401,
            case.default_challenge,
        )

    def test_step_up_keeps_the_bearer_challenge(
        self,
        challenge_clients: Clients,
        challenge_cases: dict[str, ChallengeCase],
    ) -> None:
        reply = challenge_clients["fastapi", "header"].get(
            "/challenge/step-up", headers=challenge_cases["header"].valid
        )

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (
            401,
            'Bearer error="insufficient_user_authentication", error_description="Step up.", '
            'max_age="300", acr_values="urn:mfa"',
        )

    @pytest.mark.parametrize("surface", _RAW, ids=_RAW)
    @pytest.mark.parametrize(
        "header", ["WWW-Authenticate", "wWw-AuThEnTiCaTe"], ids=["standard", "mixed"]
    )
    def test_an_explicit_challenge_keeps_its_value(
        self,
        challenge_clients: Clients,
        surface: str,
        header: str,
    ) -> None:
        reply = challenge_clients["fastapi", "header"].get(
            f"/raw/{surface}/401", params={"header": header}
        )

        assert reply.headers.get_list("www-authenticate") == ["Basic"]

    @pytest.mark.parametrize("surface", _RAW, ids=_RAW)
    @pytest.mark.parametrize("status", [403, 503], ids=["forbidden", "unavailable"])
    def test_non_401_errors_receive_no_challenge(
        self,
        challenge_clients: Clients,
        surface: str,
        status: int,
    ) -> None:
        reply = challenge_clients["fastapi", "header"].get(f"/raw/{surface}/{status}")

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (status, None)
