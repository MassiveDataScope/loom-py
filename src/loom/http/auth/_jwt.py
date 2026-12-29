"""Stateless JWT bearer authentication mechanism.

Verifies the token and projects its verified claims onto an
:class:`~loom.core.identity.identity.Identity`.  Everything downstream — role
resolution, business policies — consumes that identity and never learns a JWT
was involved.

Install the optional dependency with::

    pip install "loom-kernel[jwt]"
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from types import ModuleType
from typing import Any

from loom.core.errors.summary import ErrorSummary
from loom.core.identity import Identity
from loom.http.auth._claims import IdentityClaims
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.errors import INVALID_TOKEN_CHALLENGE, InvalidCredentials
from loom.http.auth.keys import FixedKey, Key, load_pyjwt
from loom.http.event import HttpEvent

_logger = logging.getLogger(__name__)

MECHANISM_NAME = "jwt"
"""Label recorded on every identity this mechanism issues."""


class JwtAuthenticator:
    """Authenticates callers from a stateless JWT bearer token.

    Verification is stateless: no server-side session storage, and each key
    verifies only its own algorithms. Only ``jwks_url`` reads the network.
    Signature, ``exp`` and the subject claim are always required (a token without a
    subject carries no identity to bind an authorization decision to, nor to
    audit afterwards); ``aud``/``iss`` are validated only when configured.

    Args:
        config: Validated JWT settings.
        codec: The token codec that reads and checks tokens; the ``jwt``
            module of ``pyjwt`` when omitted. Any error its ``decode`` raises
            refuses the token and is logged by type only.

    Raises:
        ImportError: If ``codec`` is omitted and the optional ``pyjwt``
            dependency is not installed.

    Example::

        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={
                    "2026-08": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=Secret(public_pem))
                },
                roles_claim="loom_sql_roles",
            )
        )
    """

    www_authenticate = "Bearer"

    def __init__(self, config: JwtAuthConfig, *, codec: ModuleType | None = None) -> None:
        self._config = config
        self._jwt = codec or load_pyjwt()
        self._claims = IdentityClaims(
            MECHANISM_NAME, config.subject_claim, config.roles_claim, config.required_claims
        )
        self._keys = config.keyring()
        self._accepted_types = frozenset(_media_type(kind) for kind in config.accepted_types)
        self._reads_header = bool(self._accepted_types) or not isinstance(self._keys, FixedKey)
        self._decode_options: dict[str, Any] = {
            "require": ["exp", config.subject_claim],
            "verify_aud": config.audience is not None,
        }

    @property
    def name(self) -> str:
        """Return the mechanism label recorded on issued identities."""
        return MECHANISM_NAME

    @property
    def provides_roles(self) -> bool:
        """Whether a verified claim binds roles to the caller identity."""
        return self._config.roles_claim is not None

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        """Verify the bearer token and project its claims onto an identity.

        Args:
            credentials: Headers and path of the request.

        Returns:
            The verified identity, or ``None`` when the request presents no
            ``Bearer`` token.

        Raises:
            InvalidCredentials: When the token fails verification or names no
                subject.
            AuthenticationUnavailable: When the provider's keys cannot be read.
        """
        token = credentials.bearer_token
        if token is None:
            return None
        claims = await self._decode(token)
        identity = None if claims is None else self._claims.identity_from(claims)
        if identity is None:
            raise InvalidCredentials(www_authenticate=INVALID_TOKEN_CHALLENGE)
        return identity

    async def _decode(self, token: str) -> Mapping[str, Any] | None:
        key = await self._key_for(token)
        if key is None:
            return None
        try:
            claims: dict[str, Any] = self._jwt.decode(
                token,
                key.material,
                algorithms=key.algorithms,
                audience=self._config.audience,
                issuer=self._config.issuer,
                leeway=self._config.leeway_seconds,
                options=self._decode_options,
            )
        except Exception as exc:  # noqa: BLE001
            _logger.debug(HttpEvent.TOKEN_INVALID, extra=ErrorSummary.of(exc).fields())
            return None
        return claims

    async def _key_for(self, token: str) -> Key | None:
        """The configured key that checks *token*, or ``None`` when none applies.

        The header is unverified here, which is safe: it only picks among the
        configured keys, and no address is ever taken from what the token says.
        """
        if not self._reads_header:
            return await self._keys.pick(None)
        return await self._key_from_header(token)

    async def _key_from_header(self, token: str) -> Key | None:
        """The key the unverified header selects, once its ``typ`` is accepted."""
        header = self._header(token)
        if header is None:
            return None
        if self._accepted_types and not self._typed(header):
            _logger.debug(HttpEvent.TOKEN_TYPE_REFUSED)
            return None
        key = await self._keys.pick(header.get("kid"))
        if key is None:
            _logger.debug(HttpEvent.TOKEN_KEY_UNKNOWN)
        return key

    def _header(self, token: str) -> Mapping[str, Any] | None:
        """The unverified header, read once per token, or ``None`` when unreadable."""
        try:
            header: Mapping[str, Any] = self._jwt.get_unverified_header(token)
        except self._jwt.PyJWTError as exc:
            _logger.debug(HttpEvent.TOKEN_INVALID, extra=ErrorSummary.of(exc).fields())
            return None
        return header

    def _typed(self, header: Mapping[str, Any]) -> bool:
        """Whether the ``typ`` header is one of the configured types (RFC 8725 §3.11)."""
        kind = header.get("typ")
        return isinstance(kind, str) and _media_type(kind) in self._accepted_types


def _media_type(kind: str) -> str:
    """Normalise a ``typ`` value as RFC 7515 §4.1.9 compares it.

    Media types compare case-insensitively, and ``application/`` may be left
    out only when the value holds no other ``/``.
    """
    lowered = kind.lower()
    rest = lowered.removeprefix("application/")
    return rest if "/" not in rest else lowered
