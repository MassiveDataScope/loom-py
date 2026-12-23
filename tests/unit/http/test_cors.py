"""CORS as configuration, with the unsafe combination made unrepresentable.

Starlette does not refuse ``allow_origins=["*"]`` together with
``allow_credentials=True``: it silently switches to reflecting the caller's
Origin and answering ``Access-Control-Allow-Credentials: true``. The wildcard
becomes "any site, with cookies", which is why the framework validates it at
parse time instead of shipping the footgun.
"""

from __future__ import annotations

import pytest

from loom.core.config.errors import ConfigError
from loom.http._cors import CorsConfig
from loom.testing import make
from tests.helpers.authenticators import RefusingAuthenticator
from tests.unit.http.doubles import CorsClient

_ORIGIN = "https://app.example.com"
_OTHER_ORIGIN = "https://evil.example.com"
_PATH = "/ping"
_CORS = {"allow_origins": [_ORIGIN]}
_PREFLIGHT = {"Origin": _ORIGIN, "Access-Control-Request-Method": "GET"}
_ALLOW_ORIGIN = "access-control-allow-origin"


class TestCorsOriginRules:
    @pytest.mark.parametrize(
        "message",
        [
            pytest.param("allow_credentials", id="names-setting"),
            pytest.param("reflects the caller's Origin", id="explains-reflection"),
        ],
    )
    def test_rejects_wildcard_credentials(self, message: str) -> None:
        with pytest.raises(ConfigError, match=message):
            CorsConfig(allow_origins=("*",), allow_credentials=True)

    def test_a_wildcard_origin_without_credentials_is_allowed(
        self,
    ) -> None:
        """A public read-only API may legitimately answer every origin."""
        assert make(CorsConfig, allow_origins=("*",)).allow_credentials is False

    def test_explicit_origins_with_credentials_are_allowed(
        self,
    ) -> None:
        """Naming the origins is exactly the safe way to use credentials."""
        config = make(CorsConfig, allow_origins=(_ORIGIN,), allow_credentials=True)
        assert config.allow_origins == (_ORIGIN,)


class TestCorsResponseHeaders:
    @pytest.mark.parametrize(
        ("cors", "origin", "allowed"),
        [
            pytest.param({}, _ORIGIN, None, id="absent"),
            pytest.param(_CORS, _ORIGIN, _ORIGIN, id="allowed"),
            pytest.param(_CORS, _OTHER_ORIGIN, None, id="unlisted"),
        ],
    )
    def test_origin_header(
        self,
        cors_client: CorsClient,
        cors: dict[str, list[str]],
        origin: str,
        allowed: str | None,
    ) -> None:
        response = cors_client(cors).get(_PATH, headers={"Origin": origin})

        assert response.headers.get(_ALLOW_ORIGIN) == allowed

    def test_a_preflight_is_answered(self, cors_client: CorsClient) -> None:
        response = cors_client(_CORS).options(_PATH, headers=_PREFLIGHT)

        assert response.status_code == 200

    def test_a_preflight_is_answered_even_with_authentication_enabled(
        self, cors_client: CorsClient
    ) -> None:
        response = cors_client(_CORS, authenticator=RefusingAuthenticator()).options(
            _PATH, headers=_PREFLIGHT
        )

        assert (response.status_code, response.headers[_ALLOW_ORIGIN]) == (200, _ORIGIN)

    def test_the_real_request_is_still_authenticated(self, cors_client: CorsClient) -> None:
        response = cors_client(_CORS, authenticator=RefusingAuthenticator()).get(
            _PATH, headers={"Origin": _ORIGIN}
        )

        assert response.status_code == 401
