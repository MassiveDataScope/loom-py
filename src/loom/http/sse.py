"""The server-sent-events wire the streaming surfaces write.

One owner for the frames, the heartbeat that keeps a silent stream alive, and
the drain that lets nothing outlive a client that went away. It knows nothing
of what a surface streams: each surface projects its own values to
:class:`ServerSentEvent` and relays the encoded frames through
:class:`HeartbeatStream`.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass, field
from typing import Final

from loom.http.json import ENCODER

MEDIA_TYPE: Final[str] = "text/event-stream"
"""Content type of a server-sent-events response."""

HEARTBEAT_MS: Final[int] = 15_000
"""Silence after which a streaming surface emits one comment frame.

Well under the 30 s idle timeout of the common reverse proxies, and not
configurable: it is a property of the wire, not of what a surface streams.
"""

HEARTBEAT_FRAME: Final[bytes] = b": ping\n\n"
"""SSE comment frame keeping a silent stream alive; clients ignore it."""

_EVENT_PREFIX: Final[bytes] = b"event: "
_DATA_PREFIX: Final[bytes] = b"data: "
_LINE_END: Final[bytes] = b"\n"
_FRAME_END: Final[bytes] = b"\n\n"


@dataclass(frozen=True, slots=True)
class ServerSentEvent:
    """One event of the stream: its JSON data and, when it has one, its name.

    Args:
        data: Value encoded as the ``data:`` line by :data:`loom.http.json.ENCODER`.
        name: The ``event:`` line; an unnamed event is a plain ``message``.

    Example::

        frame = ServerSentEvent({"text": "Demand rose "}, name="text_delta").encode()
    """

    data: object
    name: str | None = None

    def encode(self) -> bytes:
        """Return the frame: ``event: <name>``, when named, ``data: <json>`` and a blank line."""
        data = _DATA_PREFIX + ENCODER.encode(self.data) + _FRAME_END
        if self.name is None:
            return data
        return _EVENT_PREFIX + self.name.encode() + _LINE_END + data


@dataclass(slots=True)
class HeartbeatStream:
    """Encoded frames relayed with a comment frame during every long silence.

    Every silence longer than *heartbeat_ms* produces one
    :data:`HEARTBEAT_FRAME` and the race starts again. The awaited frame is
    shielded from the heartbeat, because a timeout must not tear down the run it
    is keeping alive, and it is cancelled and drained when the consumer goes
    away, so no work outlives it.

    The race lives in the iteration rather than in a background task feeding a
    queue: a background task survives the disconnect cancellation and keeps a
    run burning tokens with nobody listening. The stream is iterated once.

    Args:
        frames: Already-encoded frames to relay, in order; exhaustion ends the
            stream.
        heartbeat_ms: Silence after which a comment frame is emitted.

    Example::

        async for frame in HeartbeatStream(encoded):
            ...
    """

    frames: AsyncIterator[bytes]
    heartbeat_ms: int = HEARTBEAT_MS
    _pending: asyncio.Future[bytes | None] | None = field(default=None, init=False, repr=False)

    async def __aiter__(self) -> AsyncGenerator[bytes]:
        """Yield the relayed frames, interleaved with heartbeat comment frames."""
        beat = self.heartbeat_ms / 1000
        try:
            while True:
                if self._pending is None:
                    self._pending = asyncio.ensure_future(self._next_frame())
                try:
                    async with asyncio.timeout(beat):
                        frame = await asyncio.shield(self._pending)
                except TimeoutError:
                    yield HEARTBEAT_FRAME
                    continue
                self._pending = None
                if frame is None:
                    return
                yield frame
        finally:
            await self._drain()

    async def _next_frame(self) -> bytes | None:
        """Await the next frame, reporting exhaustion as ``None``."""
        try:
            return await anext(self.frames)
        except StopAsyncIteration:
            return None

    async def _drain(self) -> None:
        """Cancel the awaited frame and wait for it, so nothing outlives the stream.

        The wait is shielded and repeated until the frame task is done. A server
        that cancels its handler again at every checkpoint (an ``anyio`` cancel
        scope does, after a disconnect) would otherwise cancel the frame task a
        second time through the bare await, cutting the output hook it shields,
        and then return early, letting the caller close a generator that task is
        still running.
        """
        pending = self._pending
        if pending is None:
            return
        pending.cancel()
        while not pending.done():
            try:
                await asyncio.shield(pending)
            except (Exception, asyncio.CancelledError):
                continue
