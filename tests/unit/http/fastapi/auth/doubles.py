"""Constants, doubles and factory signatures of the FastAPI authentication wiring tests."""

from __future__ import annotations

from typing import Protocol


class UnresolvedClaimsProject(Protocol):
    """A project whose *unresolved* JWT claims resolve to nothing, with *silenced* deploy checks."""

    def __call__(
        self, silenced: tuple[str, ...] = ..., unresolved: tuple[str, ...] = ...
    ) -> str: ...
