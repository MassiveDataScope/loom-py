"""Key material and factory signatures shared by the HTTP authentication tests."""

from __future__ import annotations

import base64
from collections.abc import Mapping
from dataclasses import dataclass
from types import ModuleType
from typing import Any, Protocol, cast

import httpx
import jwt as pyjwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa
from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes
from fastapi import FastAPI
from jwt.algorithms import OKPAlgorithm, RSAAlgorithm

from loom.core.identity import Identity
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import JwtAuthConfig, JwtIssuerConfig
from loom.http.auth.keys import JwtAlgorithm, JwtPublicKey
from loom.http.auth.middleware import RequestCaller
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE

KID = "2026-08"
"""The key id an :class:`IssuerConfig` stamps on its tokens."""

LOCKED_PATH = "/who"
"""The route of a locked app that echoes the caller's identity."""

OPEN_PATH = "/health"
"""The public route of a locked app, answering with the subject it runs as."""

AUTH_LOGGER = "loom.http.auth.middleware"
"""The logger the lock of a private route writes its refusals and outages to."""

JWT_LOGGER = "loom.http.auth._jwt"
"""The logger the JWT authenticator writes the tokens it refuses to."""

OUTAGE = "https://idp.internal/jwks unreachable"
"""The reason an unavailable mechanism gives, which only the operator's log may show."""

GATEWAY_CLAIMS: Mapping[str, Any] = {
    "iss": "https://idp.example.com",
    "aud": "shop-api",
    "sub": "8b1f",
    "exp": "1798761600",
    "company": "acme",
    "role": "buyer",
    "token_use": "access",
}
"""The claims of one token as API Gateway passes them: every value is text."""

ADA = make(
    Identity,
    subject="ada@example.com",
    roles=("role_biz_sales", "role_biz_market"),
    attributes={"store": "madrid"},
    mechanism="jwt",
)
"""The caller the issuer tests mint tokens for."""

BROKEN_PEM = "-----BEGIN PRIVATE KEY-----\nnot base64 at all\n-----END PRIVATE KEY-----"
"""A PEM private key whose body does not parse."""


@dataclass(frozen=True, slots=True)
class KeyMaterial:
    """One asymmetric key pair, in every form a JWT configuration may hold it.

    Attributes:
        private_key: The private key, which signs tokens.
    """

    private_key: PrivateKeyTypes

    @classmethod
    def ed25519(cls) -> KeyMaterial:
        """A fresh Ed25519 pair."""
        return cls(ed25519.Ed25519PrivateKey.generate())

    @classmethod
    def rsa(cls, bits: int = 2048) -> KeyMaterial:
        """A fresh RSA pair of *bits*."""
        return cls(rsa.generate_private_key(public_exponent=65537, key_size=bits))

    @classmethod
    def ec(cls, curve: ec.EllipticCurve) -> KeyMaterial:
        """A fresh pair on *curve*."""
        return cls(ec.generate_private_key(curve))

    @property
    def private_pem(self) -> str:
        """The private key as unencrypted PKCS#8 PEM."""
        return self.private_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode()

    @property
    def public_pem(self) -> str:
        """The public key as SubjectPublicKeyInfo PEM."""
        return self._public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        ).decode()

    @property
    def public_jwk(self) -> dict[str, Any]:
        """The public key as a provider's key set lists it, without its ``kid``."""
        is_rsa = isinstance(self.private_key, rsa.RSAPrivateKey)
        family = RSAAlgorithm if is_rsa else OKPAlgorithm
        public_key = cast(Any, self.private_key).public_key()
        return {**family.to_jwk(public_key, as_dict=True), "use": "sig"}

    def openssh(self, comment: str = "") -> str:
        """The public key as one OpenSSH line, with *comment* after it."""
        line = self._public_bytes(
            serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH
        ).decode()
        return f"{line} {comment}".rstrip()

    def der_base64(self, *, urlsafe: bool = False) -> str:
        """The public key as base64 DER, unpadded base64url when *urlsafe*."""
        der = self._public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
        )
        if urlsafe:
            return base64.urlsafe_b64encode(der).decode().rstrip("=")
        return base64.b64encode(der).decode()

    def encrypted_der_base64(self, passphrase: bytes) -> str:
        """The private key as base64 DER, encrypted under *passphrase*."""
        der = self.private_key.private_bytes(
            serialization.Encoding.DER,
            serialization.PrivateFormat.PKCS8,
            serialization.BestAvailableEncryption(passphrase),
        )
        return base64.b64encode(der).decode()

    def _public_bytes(
        self, encoding: serialization.Encoding, form: serialization.PublicFormat
    ) -> bytes:
        return cast(Any, self.private_key).public_key().public_bytes(encoding, form)


def unverified_claims(token: str) -> dict[str, Any]:
    """The claims *token* carries for the test audience, its signature left unchecked."""
    return pyjwt.decode(token, options={"verify_signature": False}, audience=TEST_AUDIENCE)


class IssuerConfig(Protocol):
    """A :class:`JwtIssuerConfig` signing with *key*; *overrides* replace any setting."""

    def __call__(self, key: str, algorithm: str = ..., /, **overrides: Any) -> JwtIssuerConfig: ...


class LockedRouteApp(Protocol):
    """An app behind *authenticator*: :data:`LOCKED_PATH` private, :data:`OPEN_PATH` public.

    Each route asks the lock itself, as a route added by hand does; each
    answers with the subject it runs as.
    """

    def __call__(self, authenticator: Authenticator) -> FastAPI: ...


class LockedGet(Protocol):
    """``GET path`` on *app* as the caller *subject* names, ``x-subject`` left out without it."""

    async def __call__(
        self, app: FastAPI, path: str, subject: str | None = ...
    ) -> httpx.Response: ...


class CallerOf(Protocol):
    """The caller of a ``GET`` to :data:`LOCKED_PATH` sending *headers*, before anyone asks."""

    def __call__(
        self, authenticator: Authenticator, *headers: tuple[bytes, bytes]
    ) -> RequestCaller: ...


class JwtGet(Protocol):
    """GET *path* through the JWT verifier built from *config*, sending *authorization*."""

    def __call__(
        self, config: JwtAuthConfig, authorization: str | None = ..., path: str = ...
    ) -> httpx.Response: ...


class IdentityApp(Protocol):
    """A fresh app whose :data:`LOCKED_PATH` answers with the identity it ran as."""

    def __call__(self) -> FastAPI: ...


class Bearer(Protocol):
    """What a request carrying *token* as its bearer credential shows an authenticator."""

    def __call__(self, token: str) -> RequestCredentials: ...


class Verifier(Protocol):
    """An authenticator reading roles from the tests' roles claim, verifying with *public_keys*.

    *algorithms* is the shared allowlist of PEM-text entries; pass ``()`` for
    ``{alg, pem}`` entries, which name their own.
    """

    def __call__(
        self,
        public_keys: Mapping[str, str | JwtPublicKey],
        /,
        algorithms: tuple[JwtAlgorithm, ...] = ...,
    ) -> JwtAuthenticator: ...


class FailingCodec(ModuleType):
    """A token codec whose ``decode`` raises *error*, as a broken backend would."""

    PyJWTError = pyjwt.PyJWTError

    def __init__(self, error: Exception) -> None:
        super().__init__("failing_codec")
        self._error = error

    def decode(self, *_args: object, **_kwargs: object) -> dict[str, object]:
        raise self._error
