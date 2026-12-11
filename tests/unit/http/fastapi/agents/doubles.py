"""Doubles and factory signatures of the HTTP agent surface's unit tests."""

from __future__ import annotations

import asyncio
from typing import Any, Protocol

from tests.helpers.ai import ScriptedEngine


class MidStreamCancel(Protocol):
    """Relay *engine*'s run, cancel the consumer after its first frame and report the survivors."""

    async def __call__(self, engine: ScriptedEngine) -> set[asyncio.Task[Any]]:
        """Return the tasks that outlived the cancelled consumer."""
        ...


class TextOnlyValue:
    """A backend value JSON has no type for; only its text can travel."""

    def __str__(self) -> str:
        """Return the value's text."""
        return "point(1,2)"
