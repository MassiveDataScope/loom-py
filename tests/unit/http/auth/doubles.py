"""Key material and factory signatures shared by the HTTP authentication tests."""

from __future__ import annotations

import base64
from dataclasses import dataclass
from typing import Any, Protocol, cast

import httpx
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa
from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes
from fastapi import FastAPI

from loom.http.auth.abc import Authenticator
from loom.http.auth.config import JwtAuthConfig, JwtIssuerConfig

AUDIENCE = "unit-test-api"
"""The audience an :class:`IssuerConfig` mints its tokens for."""

ISSUER = "unit-test-gateway"
"""The issuer an :class:`IssuerConfig` names."""

ROLES_CLAIM = "loom_sql_roles"
"""The claim an :class:`IssuerConfig` writes the caller's roles to."""

KID = "2026-08"
"""The key id an :class:`IssuerConfig` stamps on its tokens."""

GUARDED_PATH = "/who"
"""The route of a guarded app that echoes the caller's identity."""

OPEN_PATH = "/health"
"""The route of a guarded app that answers with the caller's subject only."""

TRACE_ID = "trace-auth-1"
"""The trace id a :class:`GuardedCall` serves its request under."""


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


class IssuerConfig(Protocol):
    """A :class:`JwtIssuerConfig` signing with *key*; *overrides* replace any setting."""

    def __call__(self, key: str, algorithm: str = ..., /, **overrides: Any) -> JwtIssuerConfig: ...


class GuardedApp(Protocol):
    """An app echoing the caller at :data:`GUARDED_PATH` behind *authenticator*."""

    def __call__(
        self, authenticator: Authenticator, *, exclude_paths: tuple[str, ...] = ...
    ) -> FastAPI: ...


class GuardedGet(Protocol):
    """``GET path`` on *app* as the caller *subject* names, ``x-subject`` left out without it."""

    async def __call__(
        self, app: FastAPI, path: str, subject: str | None = ...
    ) -> httpx.Response: ...


class GuardedCall(Protocol):
    """Drive the bare authentication middleware with *headers* and return what it sent."""

    async def __call__(
        self, authenticator: Authenticator, *headers: tuple[bytes, bytes]
    ) -> list[dict[str, Any]]: ...


class HmacConfig(Protocol):
    """A :class:`JwtAuthConfig` verifying HS256 with the shared test secret, with *overrides*."""

    def __call__(self, **overrides: Any) -> JwtAuthConfig: ...


class JwtGet(Protocol):
    """GET *path* through ``JwtAuthMiddleware`` built from *config*, sending *authorization*."""

    def __call__(
        self, config: JwtAuthConfig, authorization: str | None = ..., path: str = ...
    ) -> httpx.Response: ...
