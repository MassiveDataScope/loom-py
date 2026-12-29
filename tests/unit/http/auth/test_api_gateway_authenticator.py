"""``ApiGatewayAuthenticator``: the identity of a caller the gateway's authorizer verified."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config.errors import ConfigError
from loom.core.errors import InvalidValue
from loom.core.identity import Identity
from loom.http.auth._api_gateway import ApiGatewayAuthenticator
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import ApiGatewayAuthConfig, RestAuthConfig
from loom.http.auth.errors import INVALID_TOKEN_CHALLENGE, InvalidCredentials
from loom.testing import make
from loom.testing.jwt_auth import JwtTestAuth
from tests.unit.http.auth.doubles import GATEWAY_CLAIMS


class TestVerifiedClaims:
    async def test_the_verified_claims_become_the_identity(
        self, gateway_authenticator: ApiGatewayAuthenticator
    ) -> None:
        credentials = make(RequestCredentials, verified_claims=GATEWAY_CLAIMS)

        identity = await gateway_authenticator.authenticate(credentials)

        assert identity == Identity(
            subject="8b1f",
            roles=("buyer",),
            attributes={"company": "acme", "token_use": "access"},
            mechanism="api_gateway",
        )

    @pytest.mark.parametrize(
        "change",
        [
            {"iss": "https://other.example.com"},
            {"aud": "other-api"},
            {"aud": None},
            {"sub": None},
            {"sub": ""},
            {"token_use": "id"},
        ],
        ids=["issuer", "audience", "no-audience", "no-subject", "empty-subject", "id-token"],
    )
    async def test_claims_that_are_not_an_access_token_for_this_service_are_refused(
        self, change: dict[str, Any], gateway_authenticator: ApiGatewayAuthenticator
    ) -> None:
        credentials = make(RequestCredentials, verified_claims={**GATEWAY_CLAIMS, **change})

        with pytest.raises(InvalidCredentials) as refused:
            await gateway_authenticator.authenticate(credentials)

        assert refused.value.www_authenticate == INVALID_TOKEN_CHALLENGE


class TestApiGatewaySettings:
    @pytest.mark.parametrize("field", ["issuer", "audience", "subject_claim", "roles_claim"])
    def test_a_blank_setting_is_refused(self, field: str) -> None:
        with pytest.raises(ConfigError, match=f"API Gateway auth '{field}' must not be blank"):
            make(ApiGatewayAuthConfig, **{field: " "})

    def test_it_names_whose_tokens_it_accepts(self) -> None:
        with pytest.raises(ConfigError, match="requires 'audience', or 'provider' and 'client'"):
            ApiGatewayAuthConfig(issuer="https://idp.example.com")

    @pytest.mark.parametrize("other", ["jwt", "custom"])
    def test_it_excludes_every_other_mechanism(self, other: str, jwt_auth: JwtTestAuth) -> None:
        mechanisms: dict[str, Any] = {"jwt": jwt_auth.config, "custom": True}

        with pytest.raises(InvalidValue, match="keep only one"):
            RestAuthConfig(
                api_gateway=make(ApiGatewayAuthConfig, audience="shop-api"),
                **{other: mechanisms[other]},
            )
