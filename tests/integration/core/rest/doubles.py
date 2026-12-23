"""Factory signatures shared by the REST integration tests."""

from __future__ import annotations

from typing import Protocol

from fastapi.testclient import TestClient

from loom.composition import Project
from loom.core.observability.protocol import LifecycleObserver


class ObservedClient(Protocol):
    """A product client with trace ids, a failing read and a lifecycle observer when given."""

    def __call__(
        self,
        *,
        read_error: Exception | None = None,
        observer: LifecycleObserver | None = None,
    ) -> TestClient: ...


class FailingProductClient(Protocol):
    """A product client whose repository raises *error* from its *method*."""

    def __call__(self, method: str, error: Exception) -> TestClient: ...


class RestProject(Protocol):
    """An isolated SQLite REST project signing cursors with *signing*, unsigned when ``None``."""

    def __call__(self, signing: str | None, /) -> Project: ...
