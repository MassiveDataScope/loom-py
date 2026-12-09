"""Constants and factory signatures of the FastAPI authentication wiring tests."""

from __future__ import annotations

from typing import Protocol

METRICS_PATH = "/metrics"
"""The path an operator excludes so the metrics scrape needs no credentials."""

CARD_PATH = "/a2a/analyst/.well-known/agent-card.json"
"""The path an agent card is opened at, whatever the operator listed."""


class UnresolvedClaimsProject(Protocol):
    """A project whose *unresolved* JWT claims resolve to nothing, with *silenced* deploy checks."""

    def __call__(
        self, silenced: tuple[str, ...] = ..., unresolved: tuple[str, ...] = ...
    ) -> str: ...
