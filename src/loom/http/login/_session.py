"""What a login leaves in the browser: the session and its last use."""

from __future__ import annotations

import secrets
from typing import Any, Self

import msgspec

from loom.core.model.struct import StrictStruct
from loom.http.login.config import LoginExpiry


class Activity(StrictStruct, frozen=True):
    """The last use of a session, kept apart so that using it never rewrites the key.

    Attributes:
        session: The id of the session used.
        used: When, in seconds since the epoch.
    """

    session: str
    used: int


class Remaining(StrictStruct, frozen=True):
    """The seconds a session has left.

    Attributes:
        idle: Until it ends for lack of use.
        total: Until it ends in any case.
    """

    idle: int
    total: int


class Session(StrictStruct, frozen=True):
    """An open session.

    Attributes:
        id: Ties the session to its activity.
        token: The refresh token, which obtains access tokens at the provider.
        started: When the person signed in, in seconds since the epoch.
        used: When it was last used.
    """

    id: str
    token: str
    started: int
    used: int

    @classmethod
    def begin(cls, token: str, *, now: int) -> Self:
        """Open a session with the refresh *token* the provider gave."""
        return cls(id=secrets.token_urlsafe(16), token=token, started=now, used=now)

    @property
    def activity(self) -> Activity:
        """Its last use, to keep apart from it."""
        return Activity(session=self.id, used=self.used)

    def with_activity(self, activity: Activity) -> Self:
        """The same session last used as *activity* says, unless it is of another session."""
        return self.used_at(activity.used) if activity.session == self.id else self

    def used_at(self, now: int) -> Self:
        """The same session, used at *now*."""
        return msgspec.structs.replace(self, used=now)

    def remaining(self, expiry: LoginExpiry, *, now: int) -> Remaining | None:
        """What is left of it, or ``None`` when it has ended."""
        total = self.started + expiry.total - now
        idle = min(self.used + expiry.idle - now, total)
        return Remaining(idle=idle, total=total) if idle > 0 else None

    def with_token(self, token: str) -> Self:
        """The same session with the refresh *token* that replaces its own."""
        return msgspec.structs.replace(self, token=token)

    def __rich_repr__(self) -> list[tuple[str, Any]]:
        """Everything but the refresh token; ``repr`` shows the same."""
        return [("id", self.id), ("started", self.started), ("used", self.used)]


__all__ = ["Activity", "Remaining", "Session"]
