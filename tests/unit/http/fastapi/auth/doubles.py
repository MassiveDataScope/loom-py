"""Constants and factory signatures of the FastAPI authentication wiring tests."""

from __future__ import annotations

from typing import Protocol

from fastapi import FastAPI

METRICS_PATH = "/metrics"
"""The path an operator excludes so the metrics scrape needs no credentials."""


class ExcludingApp(Protocol):
    """An application whose authentication middleware serves *excluded* without credentials."""

    def __call__(self, *excluded: str) -> FastAPI: ...


class UnresolvedClaimsProject(Protocol):
    """A project whose *unresolved* JWT claims resolve to nothing, with *silenced* deploy checks."""

    def __call__(
        self, silenced: tuple[str, ...] = ..., unresolved: tuple[str, ...] = ...
    ) -> str: ...
