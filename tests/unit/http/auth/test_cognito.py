"""``provider: cognito``: the access tokens of an app client, however they are verified."""

from __future__ import annotations

from typing import Any

import jwt as pyjwt
import pytest

from loom.core.config.errors import ConfigError
from loom.core.model.redaction import Secret
from loom.http.auth._api_gateway import ApiGatewayAuthenticator
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import ApiGatewayAuthConfig, JwtAuthConfig, TokenProvider
from loom.http.auth.errors import InvalidCredentials
from loom.testing import make
from tests.unit.http.auth.doubles import Bearer, KeyMaterial
from tests.unit.http.doubles import SignToken

_POOL = "https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_shop"
_KEY = KeyMaterial.rsa()

_ACCESS = {
    "iss": _POOL,
    "sub": "ada",
    "client_id": "shop-web",
    "token_use": "access",
    "scope": "openid",
    "role": "buyer",
}
"""An access token as Cognito writes it by default: without ``aud``."""

_RULES: dict[str, Any] = {
    "provider": TokenProvider.COGNITO,
    "client": "shop-web",
    "issuer": _POOL,
    "roles_claim": "role",
}


@pytest.fixture(params=["jwt", "api_gateway"])
def mechanism(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
def published_at(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The pool publishes its key; the addresses it was read from."""
    read: list[str] = []

    def fetch_data(client: pyjwt.PyJWKClient) -> dict[str, Any]:
        read.append(client.uri)
        return {"keys": [{**_KEY.public_jwk, "kid": "k1"}]}

    monkeypatch.setattr(pyjwt.PyJWKClient, "fetch_data", fetch_data)
    return read


@pytest.fixture
def authenticator(mechanism: str, published_at: list[str]) -> Authenticator:
    del published_at
    if mechanism == "jwt":
        return JwtAuthenticator(JwtAuthConfig(**_RULES))
    return ApiGatewayAuthenticator(ApiGatewayAuthConfig(**_RULES))


@pytest.fixture
def credentials(mechanism: str, sign: SignToken, bearer: Bearer) -> Any:
    """What a request shows the mechanism when its token carries these claims."""

    def show(claims: dict[str, Any]) -> RequestCredentials:
        if mechanism == "api_gateway":
            return make(RequestCredentials, verified_claims=claims)
        return bearer(sign(_KEY.private_key, "RS256", headers={"kid": "k1"}, **claims))

    return show


@pytest.mark.parametrize("extra", [{}, {"aud": "shop-web"}], ids=["by-default", "with-aud"])
async def test_an_access_token_of_the_client_names_its_caller(
    extra: dict[str, str], authenticator: Authenticator, credentials: Any
) -> None:
    identity = await authenticator.authenticate(credentials({**_ACCESS, **extra}))

    assert identity is not None
    assert (identity.subject, identity.roles) == ("ada", ("buyer",))


@pytest.mark.parametrize(
    "change",
    [
        {"token_use": "id", "aud": "shop-web", "client_id": None},
        {"client_id": "other-web"},
        {"iss": "https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_other"},
    ],
    ids=["id-token", "other-client", "other-pool"],
)
async def test_any_other_token_is_refused(
    change: dict[str, Any], authenticator: Authenticator, credentials: Any
) -> None:
    claims = {name: text for name, text in {**_ACCESS, **change}.items() if text is not None}
    shown = credentials(claims)

    with pytest.raises(InvalidCredentials):
        await authenticator.authenticate(shown)


async def test_the_keys_are_read_from_the_pool(
    published_at: list[str], sign: SignToken, bearer: Bearer
) -> None:
    token = sign(_KEY.private_key, "RS256", headers={"kid": "k1"}, **_ACCESS)

    await JwtAuthenticator(JwtAuthConfig(**_RULES)).authenticate(bearer(token))

    assert published_at == [f"{_POOL}/.well-known/jwks.json"]


@pytest.mark.parametrize(
    ("change", "match"),
    [
        ({"client": None}, "set together"),
        ({"provider": None, "jwks_url": f"{_POOL}/keys", "algorithms": ("RS256",)}, "together"),
        ({"issuer": None}, "requires 'issuer'"),
        ({"algorithms": ("RS256",)}, "settles 'algorithms'"),
        ({"secret": Secret("s" * 32)}, "exactly one of"),
        ({"required_claims": {"token_use": "id"}}, "contradicts"),
    ],
)
def test_settings_that_do_not_fit_the_provider_are_refused(
    change: dict[str, Any], match: str
) -> None:
    with pytest.raises(ConfigError, match=match):
        JwtAuthConfig(**{**_RULES, **change})
