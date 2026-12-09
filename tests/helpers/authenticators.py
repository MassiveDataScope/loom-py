"""Authenticator doubles shared by the HTTP and REST tests."""

from __future__ import annotations

from loom.core.identity import Identity
from loom.http.auth.abc import RequestCredentials


class RefusingAuthenticator:
    """Authenticator that never accepts anyone, to prove preflights bypass it."""

    name = "never"
    provides_roles = False

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        del credentials
        return None
