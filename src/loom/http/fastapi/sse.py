"""The server-sent-events response every streaming surface answers with.

The connection is ``sse-starlette``'s: it relays the frames, sends a comment
ping during silences, stops on client disconnect and on server shutdown. loom
owns only the frames a surface encodes and the shape of the ping.

Importing ``sse-starlette`` wraps ``uvicorn``'s ``Server.handle_exit`` so open
streams end when the server begins to shut down. Call
``sse_starlette.sse.AppStatus.disable_automatic_graceful_drain()`` to opt out;
the server must then end the streams itself.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from functools import partial

from sse_starlette import EventSourceResponse, ServerSentEvent

__all__ = ["EventStreamResponse"]


class EventStreamResponse(EventSourceResponse):
    """An SSE response relaying already-encoded frames, pinging during silences.

    Each frame is sent as one body message, unchanged, so a ping never splits
    one. The ping is the comment frame ``: ping``, after the library's default
    15 s of silence: well under the 30 s idle timeout of the common reverse
    proxies.

    Args:
        frames: Encoded frames, in order; exhaustion ends the stream.

    Example::

        return EventStreamResponse(stream_sse(events))
    """

    def __init__(self, frames: AsyncIterator[bytes]) -> None:
        super().__init__(
            frames, ping_message_factory=partial(ServerSentEvent, comment="ping", sep="\n")
        )
