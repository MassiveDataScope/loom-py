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


@dataclass(slots=True)
class ResponseBody:
    """An ASGI ``send`` recording each body message, as a server would put it on the wire.

    Attributes:
        chunks: The body of every ``http.response.body`` message, in order.
        pinged: Set once :attr:`pings_wanted` comment pings were sent.
    """

    pings_wanted: int
    chunks: list[bytes] = field(default_factory=list)
    pinged: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, message: dict[str, Any]) -> None:
        """Record *message*'s body, if it carries one."""
        if message["type"] != "http.response.body":
            return
        self.chunks.append(message["body"])
        if self.chunks.count(b": ping\n\n") >= self.pings_wanted:
            self.pinged.set()

    @staticmethod
    async def never_disconnects() -> dict[str, Any]:
        """An ASGI ``receive`` whose client stays for the whole test."""
        await asyncio.Event().wait()
        return {"type": "http.disconnect"}
