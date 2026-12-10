"""Server-sent-events encoding of the agent event stream.

The wire contract: five event names, fixed payload field names, exactly one terminal frame,
``usage`` only on ``final``, and comment frames during long silences.

Two properties are deliberate and load-bearing:

* Each event owns its frame: the name is its struct tag and the payload its
  ``wire_payload``, read once per event. A chain of type tests, or reading a
  type's name at run time, would be reflection on the most frequent event of
  the whole pillar.
* The projection is all this module owns. The frame encoding and the heartbeat
  race that interleaves comment frames are the same ones the A2A surface needs
  over its JSON-RPC envelopes, so they live in :mod:`loom.http.sse` and
  :class:`AgentEventStream` composes them.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterable, AsyncIterator
from dataclasses import dataclass
from typing import cast

from loom.ai.abc import TERMINAL_EVENTS, AgentEvent, ErrorEvent
from loom.ai.event import AiEvent
from loom.http.sse import HEARTBEAT_MS, HeartbeatStream, ServerSentEvent

_logger = logging.getLogger("loom.http.fastapi.agents.streaming")


@dataclass(frozen=True, slots=True)
class AgentEventStream:
    """An agent event stream relayed as SSE frames, terminal frame last, with heartbeats.

    Iterating it encodes each event as one frame and ends at the first terminal
    one. A failure raised once the status line is long gone can only travel
    in-band, so it becomes the stream's single terminal ``error`` frame. The
    heartbeat race is :class:`~loom.http.sse.HeartbeatStream`'s: the projection
    is what the agent contract owns, the wire is not.

    Args:
        events: Agent events to encode, terminal event last.
        heartbeat_ms: Silence after which a comment frame is emitted.

    Example::

        async for frame in AgentEventStream(events):
            ...
    """

    events: AsyncIterable[AgentEvent]
    heartbeat_ms: int = HEARTBEAT_MS

    def __aiter__(self) -> AsyncIterator[bytes]:
        """Return the encoded frames, interleaved with heartbeat comment frames."""
        return aiter(HeartbeatStream(self._encoded(), heartbeat_ms=self.heartbeat_ms))

    @staticmethod
    def frame(event: AgentEvent) -> bytes:
        """Encode one agent event as its single SSE frame.

        The event's struct tag travels on the ``event:`` line as its name, and its
        ``wire_payload`` is the data, so the union's ``type`` field never appears
        inside the data payload.

        Args:
            event: Event to encode.

        Returns:
            The frame ``event: <name>\\ndata: <json>\\n\\n``.
        """
        name = cast(str, event.__struct_config__.tag)
        return ServerSentEvent(event.wire_payload, name=name).encode()

    async def _encoded(self) -> AsyncIterator[bytes]:
        try:
            async for event in self.events:
                yield self.frame(event)
                if type(event) in TERMINAL_EVENTS:
                    return
        except Exception as exc:
            _logger.warning(AiEvent.STREAM_FAILED, exc_info=exc)
            yield self.frame(ErrorEvent.from_exception(exc))
