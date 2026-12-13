"""Authentication challenge validation and mounting."""

from typing import cast

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from loom.core.config.errors import ConfigError
from loom.core.errors import InvalidValue
from loom.core.identity import Identity
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.errors import InvalidCredentials
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.error_handlers import register_error_handlers
from loom.testing import make
from tests.helpers.authenticators import HeaderAuthenticator

_HEADER = 'ApiKey header="X-API-Key"'
_INVALID = [
    pytest.param("=", id="not-a-scheme"),
    pytest.param("", id="empty"),
    pytest.param('Bearer realm="line\r\nbreak"', id="crlf"),
    pytest.param("Bearer, Basic", id="two-challenges"),
    pytest.param('Custom realm="café"', id="non-ascii"),
    pytest.param(42, id="non-string"),
    pytest.param(None, id="none"),
]


class _LegacyAuthenticator:
    """A mechanism from before the challenge became part of the port."""

    name = "legacy"
    provides_roles = False

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        return None


class _ChangingChallenge(_LegacyAuthenticator):
    def __init__(self) -> None:
        self.reads = 0

    @property
    def www_authenticate(self) -> str:
        self.reads += 1
        if self.reads > 1:
            raise RuntimeError("challenge read twice")
        return _HEADER


class TestChallengeValidation:
    @pytest.mark.parametrize("value", _INVALID)
    def test_mount_refuses_an_invalid_challenge(self, value: object) -> None:
        authenticator = HeaderAuthenticator()
        authenticator.www_authenticate = cast(str, value)
        auth = make(ResolvedAuth, authenticator=authenticator, jwt_config=None)

        with pytest.raises(ConfigError, match="www_authenticate"):
            auth.mount(FastAPI())

    def test_mount_refuses_a_missing_challenge(self) -> None:
        auth = make(
            ResolvedAuth, authenticator=cast(Authenticator, _LegacyAuthenticator()), jwt_config=None
        )

        with pytest.raises(ConfigError, match="www_authenticate"):
            auth.mount(FastAPI())

    @pytest.mark.parametrize("value", _INVALID)
    def test_direct_middleware_refuses_an_invalid_challenge(self, value: object) -> None:
        authenticator = HeaderAuthenticator()
        authenticator.www_authenticate = cast(str, value)

        with pytest.raises(InvalidValue, match="www_authenticate"):
            AuthenticationMiddleware(FastAPI(), authenticator=authenticator)

    @pytest.mark.parametrize("value", _INVALID[:-1])
    def test_refusal_rejects_an_invalid_challenge(self, value: object) -> None:
        with pytest.raises(InvalidValue, match="www_authenticate"):
            InvalidCredentials(www_authenticate=cast(str, value))

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("Bearer", id="scheme"),
            pytest.param('Bearer error="invalid_token"', id="bearer-parameter"),
            pytest.param(_HEADER, id="custom-parameter"),
            pytest.param("Custom A0+/==", id="token68"),
            pytest.param(r'Custom realm="a,b\"c", mode = fast', id="parameter-list"),
        ],
    )
    def test_valid_challenges_are_accepted_by_all_entry_points(self, value: str) -> None:
        authenticator = HeaderAuthenticator()
        authenticator.www_authenticate = value
        app = FastAPI()

        make(ResolvedAuth, authenticator=authenticator, jwt_config=None).mount(app)
        AuthenticationMiddleware(app, authenticator=authenticator)
        assert InvalidCredentials(www_authenticate=value).www_authenticate == value


class TestMountedChallenge:
    def test_mount_reads_the_challenge_once_even_across_requests(self) -> None:
        app = FastAPI()
        register_error_handlers(app)
        authenticator = _ChangingChallenge()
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
