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
            subject="person-7",
            roles=("buyer",),
            attributes={"company": "acme"},
            mechanism="api_gateway",
        )

    async def test_a_bearer_header_without_verified_claims_presents_nothing(
        self, gateway_authenticator: ApiGatewayAuthenticator
    ) -> None:
        credentials = make(
            RequestCredentials, headers={"authorization": "Bearer forged"}, verified_claims=None
        )

        assert await gateway_authenticator.authenticate(credentials) is None

    @pytest.mark.parametrize(
        "change",
        [
            {"iss": "https://other.example.com"},
            {"aud": "other-api"},
            {"aud": None},
            {"person_id": None},
            {"person_id": ""},
        ],
        ids=["issuer", "audience", "no-audience", "no-subject", "empty-subject"],
    )
    async def test_claims_for_another_service_or_naming_no_subject_are_refused(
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

    @pytest.mark.parametrize("other", ["jwt", "custom"])
    def test_it_excludes_every_other_mechanism(self, other: str, jwt_auth: JwtTestAuth) -> None:
        mechanisms: dict[str, Any] = {"jwt": jwt_auth.config, "custom": True}

        with pytest.raises(InvalidValue, match="keep only one"):
            RestAuthConfig(api_gateway=make(ApiGatewayAuthConfig), **{other: mechanisms[other]})
