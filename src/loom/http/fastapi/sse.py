"""The server-sent-events response every streaming surface answers with.

The connection is ``sse-starlette``'s: it relays the frames, sends a comment
ping during silences, stops on client disconnect and on server shutdown. loom
owns only the frames a surface encodes, the shape of the ping, and closing the
frames when the response ends.

Importing ``sse-starlette`` wraps ``uvicorn``'s ``Server.handle_exit`` so open
streams end when the server begins to shut down. Call
``sse_starlette.sse.AppStatus.disable_automatic_graceful_drain()`` to opt out;
the server must then end the streams itself.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import aclosing
from functools import partial

from sse_starlette import EventSourceResponse, ServerSentEvent
from starlette.types import Receive, Scope, Send

__all__ = ["EventStreamResponse"]


class EventStreamResponse(EventSourceResponse):
    """An SSE response relaying already-encoded frames, pinging during silences.

    Each frame is sent as one body message, unchanged, so a ping never splits
    one. The ping is the comment frame ``: ping``, after the library's default
    15 s of silence: well under the 30 s idle timeout of the common reverse
    proxies.

    The frames are closed when the response ends, whatever ended it. A client
    that leaves while a frame is being sent cancels the response with the
    frames suspended at that frame; without the close, the run behind them
    would wait for the garbage collector to leave.

    Args:
        frames: Encoded frames, in order; exhaustion ends the stream.

    Example::

        return EventStreamResponse(stream_sse(events))
    """

    def __init__(self, frames: AsyncGenerator[bytes]) -> None:
        super().__init__(
            frames, ping_message_factory=partial(ServerSentEvent, comment="ping", sep="\n")
        )
        self._frames = frames

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the stream, then close the frames."""
        async with aclosing(self._frames):
            await super().__call__(scope, receive, send)
