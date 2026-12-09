"""Doubles shared by the Prometheus adapter unit tests."""

from __future__ import annotations

from typing import Protocol

from prometheus_client import CollectorRegistry


class InstrumentContract(Protocol):
    """``(name, documentation, type, labelnames)`` of every instrument *registry* declares."""

    def __call__(
        self, registry: CollectorRegistry
    ) -> set[tuple[str, str, str, tuple[str, ...]]]: ...
