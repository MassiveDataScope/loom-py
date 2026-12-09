"""Factory signatures shared by the REST route binding unit tests."""

from __future__ import annotations

from typing import Protocol

from fastapi.testclient import TestClient


class ItemsClient(Protocol):
    """A client of a listing route reporting the pagination the router resolved."""

    def __call__(self, *, max_limit: int = ...) -> TestClient: ...
