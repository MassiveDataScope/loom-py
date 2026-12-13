"""Authentication challenge validation and mounting."""

from collections.abc import Callable
from typing import cast

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from loom.core.config.errors import ConfigError
from loom.core.errors import InvalidValue
from loom.http.auth.abc import Authenticator
from loom.http.auth.errors import InvalidCredentials
from loom.http.auth.jwt import INVALID_TOKEN_CHALLENGE
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.error_handlers import register_error_handlers
from loom.testing import make
from tests.helpers.authenticators import (
    ChangingChallengeAuthenticator,
    HeaderAuthenticator,
    LegacyAuthenticator,
)

_ENTRY_POINTS = {"mount": ConfigError, "middleware": InvalidValue, "refusal": InvalidValue}
_INVALID = {
    "not-a-scheme": "=",
    "empty": "",
    "crlf": 'Bearer realm="line\r\nbreak"',
    "two-challenges": "Bearer, Basic",
    "non-ascii": 'Custom realm="café"',
    "duplicate-param": 'Custom realm="a", REALM="b"',
    "non-string": 42,
}
_HEADER = HeaderAuthenticator.www_authenticate
_VALID = [
    pytest.param("Bearer", id="scheme"),
    pytest.param(INVALID_TOKEN_CHALLENGE, id="bearer-parameter"),
    pytest.param(_HEADER, id="custom-parameter"),
    pytest.param("Custom A0+/==", id="token68"),
    pytest.param(r'Custom realm="a, REALM=b\"c", mode = fast', id="parameter-list"),
]


class TestChallengeValidation:
    @pytest.mark.parametrize(
        ("entry_point", "error", "value"),
        [
            pytest.param(entry, error, value, id=f"{entry}-{name}")
            for entry, error in _ENTRY_POINTS.items()
            for name, value in _INVALID.items()
        ]
        + [
            pytest.param("mount", ConfigError, None, id="mount-none"),
            pytest.param("middleware", InvalidValue, None, id="middleware-none"),
        ],
    )
    def test_entry_points_reject_invalid_challenges(
        self,
        challenge_checks: dict[str, Callable[[object], object]],
        entry_point: str,
        error: type[Exception],
        value: object,
    ) -> None:
        with pytest.raises(error, match="www_authenticate"):
            challenge_checks[entry_point](value)

    def test_mount_names_the_mechanism_when_the_challenge_is_absent(self) -> None:
        auth = make(
            ResolvedAuth, authenticator=cast(Authenticator, LegacyAuthenticator()), jwt_config=None
        )

        with pytest.raises(ConfigError, match="legacy.*www_authenticate.*absent"):
            auth.mount(FastAPI())

    def test_direct_middleware_rejects_an_absent_challenge(self) -> None:
        authenticator = cast(Authenticator, LegacyAuthenticator())

        with pytest.raises(InvalidValue, match="www_authenticate"):
            AuthenticationMiddleware(FastAPI(), authenticator=authenticator)

    @pytest.mark.parametrize("entry_point", ("mount", "middleware"), ids=("mount", "middleware"))
    @pytest.mark.parametrize("value", _VALID)
    def test_entry_points_accept_valid_challenges(
        self,
        challenge_checks: dict[str, Callable[[object], object]],
        entry_point: str,
        value: str,
    ) -> None:
        challenge_checks[entry_point](value)


class TestRefusalChallenge:
    @pytest.mark.parametrize("value", [pytest.param(None, id="default"), *_VALID])
    def test_the_refusal_keeps_its_challenge(self, value: str | None) -> None:
        refusal = InvalidCredentials(www_authenticate=value)

        assert refusal.www_authenticate == value

    def test_the_validated_challenge_is_read_only(self) -> None:
        refusal = InvalidCredentials(www_authenticate=_HEADER)

        with pytest.raises(AttributeError, match="www_authenticate"):
            refusal.www_authenticate = "x\r\nSet-Cookie: a=b"


class TestMountedChallenge:
    def test_mount_reads_the_challenge_once_even_across_requests(self) -> None:
        app = FastAPI()
        register_error_handlers(app)
        authenticator = ChangingChallengeAuthenticator()
        make(ResolvedAuth, authenticator=authenticator, jwt_config=None).mount(app)
        assert authenticator.reads == 1

        @app.get("/refused")
        async def refused() -> None:
            raise HTTPException(401)

        with TestClient(app) as client:
            assert [client.get("/refused").headers["www-authenticate"] for _ in range(2)] == [
                _HEADER,
                _HEADER,
            ]
