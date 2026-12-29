"""Fixtures shared by the HTTP authentication tests."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from typing import Any, cast

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from loom.core.model.redaction import Secret
from loom.http.auth._api_gateway import ApiGatewayAuthenticator
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import ApiGatewayAuthConfig, JwtAuthConfig, JwtIssuerConfig
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.auth.issuer import JwtIssuer
from loom.http.auth.keys import JwtAlgorithm, JwtPublicKey, Key
from loom.http.auth.middleware import AuthenticationMiddleware, RequestCaller
from loom.http.fastapi._auth.wiring import ResolvedAuth
from loom.http.fastapi._error_handlers import register_error_handlers
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE, TEST_ISSUER, JwtTestAuth
from tests.helpers.asgi import http_scope
from tests.helpers.authenticators import (
    SUBJECT_HEADER,
    FailingAuthenticator,
    HeaderAuthenticator,
    UncheckedChallengeAuthenticator,
)
from tests.helpers.loggers import CapturedLog
from tests.unit.http.auth.doubles import (
    AUTH_LOGGER,
    GATEWAY_CLAIMS,
    JWT_LOGGER,
    KID,
    LOCKED_PATH,
    OPEN_PATH,
    OUTAGE,
    Bearer,
    CallerOf,
    IdentityApp,
    IssuerConfig,
    JwtGet,
    KeyMaterial,
    LockedGet,
    LockedRouteApp,
    Verifier,
)
from tests.unit.http.doubles import ROLES_CLAIM, AsgiClient, HmacConfig, SignToken


@pytest.fixture
def identity_app() -> IdentityApp:
    """Build a fresh app whose private route answers with the identity the lock verified."""

    def build() -> FastAPI:
        app = FastAPI()
        register_error_handlers(app)

        @app.get(LOCKED_PATH)
        async def who(request: Request) -> dict[str, Any]:
            caller = RequestCaller.from_scope(request.scope)
            identity = await caller.identity_for(LOCKED_PATH, is_locked=True)
            return {
                "subject": identity.subject,
                "roles": list(identity.roles),
                "mechanism": identity.mechanism,
                "email": identity.attribute("email"),
            }

        return app

    return build


@pytest.fixture
def gateway_authenticator() -> ApiGatewayAuthenticator:
    """The mechanism of a service whose authorizer verified :data:`GATEWAY_CLAIMS`."""
    return ApiGatewayAuthenticator(
        ApiGatewayAuthConfig(
            issuer=GATEWAY_CLAIMS["iss"],
            audience=GATEWAY_CLAIMS["aud"],
            required_claims={"token_use": "access"},
            roles_claim="role",
        )
    )


@pytest.fixture
def locked_route_app(identity_app: IdentityApp) -> LockedRouteApp:
    def build(authenticator: Authenticator) -> FastAPI:
        app = identity_app()

        @app.get(OPEN_PATH)
        async def health(request: Request) -> dict[str, str]:
            caller = RequestCaller.from_scope(request.scope)
            return {"subject": (await caller.identity_for(OPEN_PATH, is_locked=False)).subject}

        app.add_middleware(AuthenticationMiddleware, authenticator=authenticator)
        return app

    return build


@pytest.fixture
def locked_get(asgi_client: AsgiClient) -> LockedGet:
    async def get(app: FastAPI, path: str, subject: str | None = None) -> httpx.Response:
        headers = {} if subject is None else {SUBJECT_HEADER: subject}
        async with asgi_client(app, raise_app_exceptions=False) as client:
            return await client.get(path, headers=headers)

    return get


@pytest.fixture
def caller_of() -> CallerOf:
    def caller(authenticator: Authenticator, *headers: tuple[bytes, bytes]) -> RequestCaller:
        return RequestCaller(authenticator, http_scope(path=LOCKED_PATH, headers=list(headers)))

    return caller


@pytest.fixture
async def refused_response(
    locked_route_app: LockedRouteApp, locked_get: LockedGet
) -> httpx.Response:
    """The answer to an anonymous request on the locked route."""
    return await locked_get(locked_route_app(HeaderAuthenticator()), LOCKED_PATH)


@pytest.fixture
async def outage_response(
    locked_route_app: LockedRouteApp, locked_get: LockedGet
) -> httpx.Response:
    """The answer on the locked route while the mechanism reports :data:`OUTAGE`."""
    authenticator = FailingAuthenticator(AuthenticationUnavailable(OUTAGE))
    return await locked_get(locked_route_app(authenticator), LOCKED_PATH)


@pytest.fixture
def auth_log(caplog: pytest.LogCaptureFixture) -> CapturedLog:
    """What the authentication middleware logged, from DEBUG up, while the test ran."""
    caplog.set_level(logging.DEBUG, logger=AUTH_LOGGER)
    return CapturedLog(caplog, AUTH_LOGGER)


@pytest.fixture
def jwt_log(caplog: pytest.LogCaptureFixture) -> CapturedLog:
    """What the JWT authenticator logged, from DEBUG up, while the test ran."""
    caplog.set_level(logging.DEBUG, logger=JWT_LOGGER)
    return CapturedLog(caplog, JWT_LOGGER)


@pytest.fixture
def bearer() -> Bearer:
    """What a request carrying *token* as its bearer credential shows an authenticator."""

    def credentials(token: str) -> RequestCredentials:
        return make(RequestCredentials, headers={"authorization": f"Bearer {token}"}, path="/")

    return credentials


@pytest.fixture
def issuer_config() -> IssuerConfig:
    def config(
        key: str, algorithm: str = JwtAlgorithm.EDDSA, /, **overrides: Any
    ) -> JwtIssuerConfig:
        settings: dict[str, Any] = {
            "signing_key": Secret(key),
            "algorithm": algorithm,
            "audience": TEST_AUDIENCE,
            "issuer": TEST_ISSUER,
            "roles_claim": ROLES_CLAIM,
            "ttl_seconds": 900,
            "kid": KID,
            **overrides,
        }
        return make(JwtIssuerConfig, **settings)

    return config


@pytest.fixture
def inline_secret_config(jwt_auth: JwtTestAuth) -> JwtAuthConfig:
    """Return a verifier config that holds a secret directly."""
    return make(JwtAuthConfig, secret=Secret(jwt_auth.secret), algorithms=(JwtAlgorithm.HS256,))


@pytest.fixture
def jwt_get(identity_app: IdentityApp) -> JwtGet:
    def get(
        config: JwtAuthConfig, authorization: str | None = None, path: str = LOCKED_PATH
    ) -> httpx.Response:
        app = identity_app()
        app.add_middleware(AuthenticationMiddleware, authenticator=JwtAuthenticator(config))
        headers = {} if authorization is None else {"Authorization": authorization}
        with TestClient(app, raise_server_exceptions=False) as client:
            return client.get(path, headers=headers)

    return get


@pytest.fixture
def authenticated_response(
    hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
) -> httpx.Response:
    """Return the locked route's response to a valid bearer token."""
    return jwt_get(hmac_config(), f"Bearer {sign()}")


@pytest.fixture
async def loaded_hmac_key(hmac_config: HmacConfig) -> Key:
    """Return the key selected by the secret-path verifier."""
    key = await hmac_config().keyring().pick(None)
    assert key is not None
    return key


@pytest.fixture
def ed25519() -> KeyMaterial:
    """A fresh Ed25519 key pair, the issuer's default algorithm."""
    return KeyMaterial.ed25519()


@pytest.fixture
def verifier() -> Verifier:
    def build(
        public_keys: Mapping[str, str | JwtPublicKey],
        /,
        algorithms: tuple[JwtAlgorithm, ...] = (JwtAlgorithm.EDDSA,),
    ) -> JwtAuthenticator:
        config = make(
            JwtAuthConfig,
            public_keys=dict(public_keys),
            algorithms=algorithms,
            roles_claim=ROLES_CLAIM,
        )
        return JwtAuthenticator(config)

    return build


@pytest.fixture
def issuer(issuer_config: IssuerConfig, ed25519: KeyMaterial) -> JwtIssuer:
    """An EdDSA issuer signing with :func:`ed25519` under :data:`KID`."""
    return JwtIssuer(issuer_config(ed25519.private_pem))


@pytest.fixture
def challenge_checks() -> dict[str, Callable[[object], object]]:
    """Expose each public entry point that accepts a challenge."""
    return {
        "resolution": lambda value: make(
            ResolvedAuth, authenticator=UncheckedChallengeAuthenticator(value), jwt_config=None
        ),
        "middleware": lambda value: AuthenticationMiddleware(
            FastAPI(), authenticator=UncheckedChallengeAuthenticator(value)
        ),
        "refusal": lambda value: InvalidCredentials(www_authenticate=cast(str | None, value)),
    }
