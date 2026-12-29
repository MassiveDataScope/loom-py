"""Signing a person in: out to the identity provider and back."""

from __future__ import annotations

import secrets
from collections.abc import Mapping
from typing import Protocol, Self

from loom.core.model.struct import StrictStruct
from loom.http.auth.errors import InvalidCredentials
from loom.http.login._session import Session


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

    def accepts(self, answer: Mapping[str, str]) -> bool:
        """Whether *answer* carries a code and answers this attempt."""
        state = answer.get("state", "").encode()
        return "code" in answer and secrets.compare_digest(state, self.state.encode())

    def __repr__(self) -> str:
        return f"Attempt(page={self.page!r})"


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


class Login:
    """Signs people in at an identity provider.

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

    async def callback(
        self, attempt: Attempt | None, answer: Mapping[str, str], *, now: int
    ) -> Session:
        """Open the session of the person the provider sent back with *answer*.

        Raises:
            InvalidCredentials: When *answer* is not the one *attempt* waits for,
                or the provider refuses its code.
            AuthenticationUnavailable: When the provider cannot answer.
        """
        if attempt is None or not attempt.accepts(answer):
            raise InvalidCredentials("The login was refused.")
        token = await self._provider.exchange(answer["code"], attempt)
        return Session.begin(token, now=now)
