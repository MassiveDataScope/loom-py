"""Contract every authentication mechanism implements.

The framework never learns what a token is: it hands an
:class:`Authenticator` the credentials of one request and receives an
:class:`~loom.core.identity.identity.Identity` or a refusal.  A JWT, a mutual
TLS certificate, a signed header or an opaque session all fit the same shape.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Protocol, runtime_checkable

from loom.core.identity import AuthenticationMechanism, Identity

__all__ = ["Authenticator", "RequestCredentials"]

_AUTHORIZATION_HEADER = "authorization"
_BEARER_SCHEME = "bearer"


@dataclass(frozen=True, slots=True)
class RequestCredentials:
    """What an authenticator is allowed to look at, free of any ASGI type.

    Deliberately narrow: everything an authentication mechanism may legitimately
    read, and nothing that would let it reach into request handling.  The body
    is absent on purpose — authenticating on it would require buffering the
    request before deciding whether the caller exists.

    Attributes:
        headers: Request headers keyed by lowercase name.
        path: Request path, so a mechanism can scope itself per route.
        client_host: Peer address when the server exposes one, else ``None``.
        verified_claims: Token claims the transport's platform verified before
            calling the application, never read from a header; ``None`` when it
            verified no token.

    Example::

        credentials = RequestCredentials(
            headers={"authorization": "Bearer ..."},
            path="/sql/analytics",
        )
    """

    headers: Mapping[str, str]
    path: str
    client_host: str | None = None
    verified_claims: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        """Freeze the header mapping so an authenticator cannot rewrite it."""
        lowered = {name.lower(): value for name, value in self.headers.items()}
        object.__setattr__(self, "headers", MappingProxyType(lowered))

    def header(self, name: str) -> str | None:
        """Return a header value by case-insensitive name.

        Args:
            name: Header name in any casing.

        Returns:
            The header value, or ``None`` when the header is absent.
        """
        return self.headers.get(name.lower())

    @property
    def bearer_token(self) -> str | None:
        """The token of a ``Bearer`` ``Authorization`` header, or ``None`` without one.

        Another scheme or an empty token is no bearer token (RFC 6750 §2.1).
        """
        scheme, _, token = (self.header(_AUTHORIZATION_HEADER) or "").strip().partition(" ")
        token = token.strip()
        if scheme.lower() != _BEARER_SCHEME or not token:
            return None
        return token


@runtime_checkable
class Authenticator(AuthenticationMechanism, Protocol):
    """Turns the credentials of one request into a verified identity.

    Implementations must be stateless with respect to the request and safe to
    share across concurrent calls: one instance serves the whole application.
    It is asked at most once per request, the first time a route that requires
    a caller, or an agent open to anonymous callers, resolves it.

    The mechanism alone decides whether the request presented a credential:
    loom never guesses it from a header. Its three answers are an identity,
    ``None`` for a request presenting nothing it reads, and
    :class:`InvalidCredentials` for a credential it refuses; it raises
    :class:`AuthenticationUnavailable` when it cannot decide.

    Example::

        class ApiKeyAuthenticator:
            name = "api-key"
            provides_roles = True
            www_authenticate = 'ApiKey header="X-API-Key"'

            async def authenticate(self, credentials):
                key = credentials.header("x-api-key")
                if key is None:
                    return None
                owner = await self._keys.owner_of(key)
                if owner is None:
                    raise InvalidCredentials()
                return Identity(subject=owner.id, roles=owner.roles, mechanism=self.name)
    """

    @property
    def www_authenticate(self) -> str:
        """Return the default challenge for a request this mechanism could not verify.

        Supply one ASCII RFC 9110 §11.3 challenge, for example ``Bearer`` or
        ``ApiKey header="X-API-Key"``. Loom validates and captures the value
        when mounting the mechanism; subsequent changes to the property are
        ignored. A refusal can supply a different value
        through :class:`InvalidCredentials`.

        Step-up challenges for already authenticated callers use OAuth Bearer
        only (RFC 9470). Loom builds those challenges independently of this
        property.
        """
        ...

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        """Verify *credentials* and return the caller they identify.

        Args:
            credentials: Headers, path and peer address of the request.

        Returns:
            The verified identity, or ``None`` when the request presents no
            credential this mechanism reads.

        Raises:
            InvalidCredentials: When the request presented a credential and
                the mechanism refused it. The refusal carries no reason on
                purpose: the response must not become an oracle about which
                part of the credential failed.
            AuthenticationUnavailable: When the credentials cannot be verified
                right now because a dependency of the mechanism is down.
        """
        ...
