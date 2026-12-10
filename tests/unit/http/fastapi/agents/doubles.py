"""Doubles and factory signatures of the HTTP agent surface's unit tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any, Protocol

from loom.ai.abc import AgentEvent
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


@dataclass(frozen=True, slots=True)
class HeldReplay:
    """Replays *before*, stays silent until :attr:`release` is set, then replays *after*."""

    before: tuple[AgentEvent, ...]
    after: tuple[AgentEvent, ...]
    release: asyncio.Event = field(default_factory=asyncio.Event)

    async def __aiter__(self) -> AsyncIterator[AgentEvent]:
        """Yield *before*, wait for the release, then yield *after*."""
        for event in self.before:
            yield event
        await self.release.wait()
        for event in self.after:
            yield event
