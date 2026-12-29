"""Authentication from the claims an API gateway verified before calling the application."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from loom.core.identity import Identity
from loom.http.auth._claims import IdentityClaims
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import ApiGatewayAuthConfig
from loom.http.auth.errors import INVALID_TOKEN_CHALLENGE, InvalidCredentials


class ApiGatewayAuthenticator:
    """Authenticates callers from the claims the gateway's JWT authorizer verified.

    The gateway checks the signature and the expiry. This mechanism reads
    only :attr:`RequestCredentials.verified_claims`, never a header, and
    compares ``iss`` and ``aud`` with the configured ones.

    Args:
        config: Validated settings of the gateway's authorizer.
    """

    name = "api_gateway"
    www_authenticate = "Bearer"

    def __init__(self, config: ApiGatewayAuthConfig) -> None:
        self._config = config
        self._claims = IdentityClaims(
            self.name, config.subject_claim, config.roles_claim, config.required_claims
        )

    @property
    def provides_roles(self) -> bool:
        """Whether a verified claim binds roles to the caller identity."""
        return self._config.roles_claim is not None

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        """Project the verified claims of the request onto an identity.

        Returns:
            The caller, or ``None`` when the gateway verified no token.

        Raises:
            InvalidCredentials: When the claims are for another issuer or
                audience, or name no subject.
        """
        claims = credentials.verified_claims
        if claims is None:
            return None
        identity = self._claims.identity_from(claims) if self._is_addressed_here(claims) else None
        if identity is None:
            raise InvalidCredentials(www_authenticate=INVALID_TOKEN_CHALLENGE)
        return identity

    def _is_addressed_here(self, claims: Mapping[str, Any]) -> bool:
        config = self._config
        return claims.get("iss") == config.issuer and claims.get("aud") == config.audience
