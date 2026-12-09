"""Doubles shared by the HTTP unit tests."""

from __future__ import annotations

from typing import Any, Protocol

from fastapi.testclient import TestClient

from loom.http.auth.abc import Authenticator


class CorsClient(Protocol):
    def __call__(
        self, cors: dict[str, Any] | None = None, authenticator: Authenticator | None = None
    ) -> TestClient: ...
