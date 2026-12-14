"""Authenticator doubles shared by the HTTP and REST tests, each with the full port."""

from __future__ import annotations

from typing import cast

from loom.core.identity import Identity
from loom.http.auth.abc import Authenticator, InvalidCredentials, RequestCredentials
from loom.testing import make

SUBJECT_HEADER = "x-subject"
"""The header :class:`HeaderAuthenticator` reads the caller's subject from."""

ROLES_HEADER = "x-roles"
"""The header :class:`HeaderAuthenticator` reads the caller's comma-separated roles from."""


class RefusingAuthenticator:
    """Authenticator that reads nothing and so accepts no one, to prove preflights bypass it."""

    name = "never"
    provides_roles = False
    www_authenticate = "Bearer"

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        del credentials
        return None


class HeaderAuthenticator:
    """Authenticates the subject and roles plain headers name: deliberately not a JWT.

    No subject header presents nothing; a blank one is a credential it
    refuses. The identity carries the subject's ``email`` attribute; every
    credential it is asked about is kept in :attr:`seen`.
    """

    name = "test-header"
    provides_roles = True

    www_authenticate = 'ApiKey header="X-Subject"'

    def __init__(self, *, refusal_challenge: str | None = None) -> None:
        self._refusal_challenge = refusal_challenge
        self.seen: list[RequestCredentials] = []

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        self.seen.append(credentials)
        subject = credentials.header(SUBJECT_HEADER)
        if subject is None:
            return None
        if not subject.strip():
            raise InvalidCredentials(www_authenticate=self._refusal_challenge)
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
    www_authenticate = "Bearer"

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
    www_authenticate = "Bearer"

    def __init__(self, error: Exception) -> None:
        self._error = error

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        raise self._error


class RecordingAuthenticator:
    """Asks *mechanism* and keeps the path of every request it was asked about in :attr:`seen`."""

    def __init__(self, mechanism: Authenticator) -> None:
        self._mechanism = mechanism
        self.name = mechanism.name
        self.provides_roles = mechanism.provides_roles
        self.seen: list[str] = []

    @property
    def www_authenticate(self) -> str:
        return self._mechanism.www_authenticate

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        self.seen.append(credentials.path)
        return await self._mechanism.authenticate(credentials)


class LegacyAuthenticator:
    """A mechanism from before the challenge became part of the port."""

    name = "legacy"
    provides_roles = False

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        return None


class UncheckedChallengeAuthenticator(LegacyAuthenticator):
    """Expose an unchecked challenge so transport entry points can validate it."""

    def __init__(self, value: object) -> None:
        self.www_authenticate = cast(str, value)


class ChangingChallengeAuthenticator(LegacyAuthenticator):
    """Expose the header challenge once, then fail if the mechanism is read again."""

    def __init__(self) -> None:
        self.reads = 0

    @property
    def www_authenticate(self) -> str:
        self.reads += 1
        if self.reads > 1:
            raise RuntimeError("challenge read twice")
        return HeaderAuthenticator.www_authenticate


class NonCallableAuthenticator:
    name = "non-callable"
    provides_roles = False
    www_authenticate = "Bearer"
    authenticate = 42


class SynchronousAuthenticator:
    name = "synchronous"
    provides_roles = False
    www_authenticate = "Bearer"

    def authenticate(self, credentials: object) -> None:
        return None


class NamelessAuthenticator:
    """An otherwise asynchronous binding that lacks the mechanism name."""

    provides_roles = False
    www_authenticate = "Bearer"

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        return None
