"""Authenticator doubles shared by the HTTP and REST tests, each with the full port."""

from __future__ import annotations

from loom.core.identity import Identity
from loom.http.auth.abc import RequestCredentials
from loom.testing import make

SUBJECT_HEADER = "x-subject"
"""The header :class:`HeaderAuthenticator` reads the caller's subject from."""

ROLES_HEADER = "x-roles"
"""The header :class:`HeaderAuthenticator` reads the caller's comma-separated roles from."""

FOREIGN_EXCLUSIONS_REFUSAL = (
    "The mounted 'AuthenticationMiddleware' was not given the application's AuthExclusions, "
    "so the paths it serves without credentials are not the ones verified. Mount it through "
    "create_app(), or pass that object as its 'exclude_paths'."
)
"""Why startup aborts when the authentication middleware was given another exclusion list."""


class RefusingAuthenticator:
    """Authenticator that never accepts anyone, to prove preflights bypass it."""

    name = "never"
    provides_roles = False

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        del credentials
        return None


class HeaderAuthenticator:
    """Authenticates the subject and roles plain headers name: deliberately not a JWT.

    The identity carries the subject's ``email`` attribute; every credential it
    is asked about is kept in :attr:`seen`.
    """

    name = "test-header"
    provides_roles = True

    def __init__(self) -> None:
        self.seen: list[RequestCredentials] = []

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        self.seen.append(credentials)
        subject = credentials.header(SUBJECT_HEADER)
        if subject is None:
            return None
        roles = tuple(role for role in (credentials.header(ROLES_HEADER) or "").split(",") if role)
        return make(
            Identity,
            subject=subject,
            roles=roles,
            attributes={"email": f"{subject}@example.com"},
            mechanism=self.name,
        )


class AcceptingAuthenticator:
    """Accepts every caller as *identity*, whatever the request carries."""

    name = "accepting"

    def __init__(self, identity: Identity, *, provides_roles: bool = True) -> None:
        self._identity = identity
        self.provides_roles = provides_roles

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        del credentials
        return self._identity


class FailingAuthenticator:
    """Raises *error* instead of deciding, as a mechanism whose dependencies are down does."""

    name = "failing"
    provides_roles = True

    def __init__(self, error: Exception) -> None:
        self._error = error

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        raise self._error
