"""A person going through a login, from their browser."""

from __future__ import annotations

import httpx
from fastapi.testclient import TestClient

from tests.unit.http.login.provider import FakeProvider


class Journey:
    """One person signing in with *browser* at *provider*."""

    def __init__(self, browser: TestClient, provider: FakeProvider) -> None:
        self.browser = browser
        self.provider = provider

    def leave(self, **query: str) -> httpx.Response:
        return self.browser.get("/auth/login", params=query)

    def come_back(self, answer: dict[str, str]) -> httpx.Response:
        return self.browser.get("/auth/callback", params=answer)

    def sign_in(self, **query: str) -> httpx.Response:
        return self.come_back(self.provider.sign_in(self.leave(**query).headers["location"]))

    @property
    def cookies(self) -> set[str]:
        return set(self.browser.cookies.keys())
