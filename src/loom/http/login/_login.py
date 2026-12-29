"""Signing a person in: out to the identity provider and back."""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Mapping
from typing import Any, Final, Protocol, Self

from loom.core.model.struct import StrictStruct
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.event import HttpEvent
from loom.http.login._session import Session

_logger = logging.getLogger(__name__)

_OUTAGES: Final = frozenset({"server_error", "temporarily_unavailable"})
"""The ``error`` values with which a provider says it could not answer (RFC 6749 §4.1.2.1)."""


class Attempt(StrictStruct, frozen=True):
    """One attempt to sign in, kept by the browser until the provider sends it back.

    Attributes:
        page: The page to open once signed in.
        state: Ties the provider's answer to this browser.
        nonce: Ties the identity token to this attempt.
        verifier: Proves the code is redeemed by who asked for it (PKCE).
    """

    page: str
    state: str
    nonce: str
    verifier: str

    @classmethod
    def begin(cls, page: str) -> Self:
        """A new attempt with fresh random values, returning to *page*."""
        return cls(
            page=page,
            state=secrets.token_urlsafe(32),
            nonce=secrets.token_urlsafe(32),
            verifier=secrets.token_urlsafe(48),
        )

    def is_answered_by(self, answer: Mapping[str, str]) -> bool:
        """Whether *answer* carries the state of this attempt."""
        state = answer.get("state", "").encode()
        return secrets.compare_digest(state, self.state.encode())

    def __rich_repr__(self) -> list[tuple[str, Any]]:
        """The page alone, for the rest is secret; ``repr`` shows the same."""
        return [("page", self.page)]


class Grant(StrictStruct, frozen=True):
    """What a refresh token obtains.

    Attributes:
        access: The access token.
        seconds: How long it lasts.
        refresh: The refresh token that replaces the one used, when the provider rotates it.
    """

    access: str
    seconds: int
    refresh: str | None = None

    def __rich_repr__(self) -> list[tuple[str, Any]]:
        """How long it lasts alone; ``repr`` shows the same."""
        return [("seconds", self.seconds)]


class Provider(Protocol):
    """The identity provider, as a login needs it."""

    async def authorize(self, attempt: Attempt, *, prompt: str | None) -> str:
        """The address where the person signs in; *prompt* ``login`` asks for credentials again.

        Raises:
            AuthenticationUnavailable: When the provider cannot be reached.
        """
        ...

    async def exchange(self, code: str, attempt: Attempt) -> str:
        """The refresh token *code* is worth, once its identity token is verified.

        Raises:
            InvalidCredentials: When the code or the identity token is refused.
            AuthenticationUnavailable: When the provider cannot answer.
        """
        ...

    async def refresh(self, token: str) -> Grant:
        """What the refresh *token* obtains now.

        Raises:
            InvalidCredentials: When the provider no longer accepts it.
            AuthenticationUnavailable: When the provider cannot answer.
        """
        ...

    async def revoke(self, token: str) -> None:
        """Make the refresh *token* worthless.

        Raises:
            AuthenticationUnavailable: When the provider does not confirm it.
        """
        ...

    async def logout_address(self) -> str | None:
        """Where the person signs out of the provider too, or ``None`` when it has no such page.

        Raises:
            AuthenticationUnavailable: When the provider cannot be reached.
        """
        ...


class Login:
    """Signs people in at an identity provider, keeps them in and signs them out.

    Args:
        provider: The identity provider.
    """

    def __init__(self, provider: Provider) -> None:
        self._provider = provider

    async def start(self, attempt: Attempt, *, prompt: str | None = None) -> str:
        """The address of the provider where *attempt* goes on.

        Raises:
            AuthenticationUnavailable: When the provider cannot be reached.
        """
        return await self._provider.authorize(attempt, prompt=prompt)

    async def callback(self, attempt: Attempt, answer: Mapping[str, str], *, now: int) -> Session:
        """Open the session of the person the provider sent back with *answer*.

        Raises:
            InvalidCredentials: When *answer* is not the one *attempt* waits for,
                or the provider refuses its code.
            AuthenticationUnavailable: When the provider cannot answer.
        """
        if not attempt.is_answered_by(answer):
            raise InvalidCredentials()
        if answer.get("error") in _OUTAGES:
            raise AuthenticationUnavailable("the identity provider could not sign the person in")
        code = answer.get("code")
        if not code:
            raise InvalidCredentials()
        token = await self._provider.exchange(code, attempt)
        return Session.begin(token, now=now)

    async def token(self, session: Session) -> Grant:
        """A new access token for the person of *session*.

        Raises:
            InvalidCredentials: When the provider has ended the session.
            AuthenticationUnavailable: When the provider cannot answer.
        """
        return await self._provider.refresh(session.token)

    async def logout(self, session: Session | None) -> str | None:
        """End *session* at the provider; the address where the person signs out of it too.

        A provider that fails does not keep the person in: the failure is
        logged, since the refresh token may still be valid. Both are asked at
        once, so a provider that hangs is waited for only once.
        """
        address, _ = await asyncio.gather(self._logout_address(), self._revoke(session))
        return address

    async def _logout_address(self) -> str | None:
        try:
            return await self._provider.logout_address()
        except AuthenticationUnavailable:
            _logger.warning(HttpEvent.LOGIN_UNAVAILABLE, exc_info=True)
            return None

    async def _revoke(self, session: Session | None) -> None:
        if session is None:
            return
        try:
            await self._provider.revoke(session.token)
        except AuthenticationUnavailable:
            _logger.warning(HttpEvent.LOGOUT_INCOMPLETE, exc_info=True)
