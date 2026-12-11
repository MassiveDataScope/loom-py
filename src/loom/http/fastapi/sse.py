"""The server-sent-events response every streaming surface answers with.

The connection is ``sse-starlette``'s: it relays the frames, sends a comment
ping during silences, stops on client disconnect and on server shutdown. loom
owns only the frames a surface encodes, the shape of the ping, and closing the
frames when the relay ends.

Importing ``sse-starlette`` wraps ``uvicorn``'s ``Server.handle_exit`` so open
streams end when the server begins to shut down. Call
``sse_starlette.sse.AppStatus.disable_automatic_graceful_drain()`` to opt out;
the server must then end the streams itself.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from functools import partial

from anyio import CancelScope
from sse_starlette import EventSourceResponse, ServerSentEvent
from starlette.requests import ClientDisconnect
from starlette.types import Message, Send

__all__ = ["EventStreamResponse"]


class EventStreamResponse(EventSourceResponse):
    """An SSE response relaying already-encoded frames, pinging during silences.

    Each frame is sent as one body message, unchanged, so a ping never splits
    one. The ping is the comment frame ``: ping``, every 15 s from the start of
    the stream (the library's default): well under the 30 s idle timeout of the
    common reverse proxies.

    The relay task closes frames suspended during a send, including on client
    disconnect and server shutdown. Frame generators must keep their cleanup
    bounded because the close is shielded from cancellation. Loom's run stream
    bounds its cleanup with the run's wind-down policy.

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

    async def _stream_response(self, send: Send) -> None:
        """Relay frames and close them in the relay task before it exits."""

        async def send_frame(message: Message) -> None:
            try:
                await send(message)
            except OSError as exc:
                raise ClientDisconnect() from exc

        try:
            await super()._stream_response(send_frame)
        finally:
            with CancelScope(shield=True):
                await self._frames.aclose()
