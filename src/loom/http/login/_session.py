"""What a login leaves in the browser: the session and its last use."""

from __future__ import annotations

import secrets
from typing import Any, Self

from loom.core.model.struct import StrictStruct


class Activity(StrictStruct, frozen=True):
    """The last use of a session, kept apart so that using it never rewrites the key.

    Attributes:
        session: The id of the session used.
        used: When, in seconds since the epoch.
    """

    session: str
    used: int


class Session(StrictStruct, frozen=True):
    """An open session.

    Attributes:
        id: Ties the session to its activity.
        token: The refresh token, which obtains access tokens at the provider.
        started: When the person signed in, in seconds since the epoch.
    """

    id: str
    token: str
    started: int

    @classmethod
    def begin(cls, token: str, *, now: int) -> Self:
        """Open a session with the refresh *token* the provider gave."""
        return cls(id=secrets.token_urlsafe(16), token=token, started=now)

    @property
    def first_use(self) -> Activity:
        """The activity of a session that was just opened."""
        return Activity(session=self.id, used=self.started)

    def __rich_repr__(self) -> list[tuple[str, Any]]:
        """Everything but the refresh token; ``repr`` shows the same."""
        return [("id", self.id), ("started", self.started)]


__all__ = ["Activity", "Session"]
