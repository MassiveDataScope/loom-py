"""Doubles shared by the Prometheus adapter unit tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol

from prometheus_client import CollectorRegistry

from loom.stores.sqlalchemy.session_manager import SessionManager

PoolSample = Callable[[str], float | None]
"""Read one pool series of the shop server's default database, ``None`` when unreported."""


class InstrumentContract(Protocol):
    """``(name, documentation, type, labelnames)`` of every instrument *registry* declares."""

    def __call__(
        self, registry: CollectorRegistry
    ) -> set[tuple[str, str, str, tuple[str, ...]]]: ...


class PoolManagerFactory(Protocol):
    """Build a ``SessionManager`` on a pool of *size*, reporting its pool when *instrumented*."""

    def __call__(self, *, size: int = 1, instrumented: bool = True) -> SessionManager: ...


class RecordedSamples(Protocol):
    """``(labels, value)`` of every sample named *name* the registry holds."""

    def __call__(self, name: str) -> list[tuple[dict[str, str], float]]: ...
