"""The server-sent-events response every streaming surface answers with.

The connection is ``sse-starlette``'s: it relays the frames, sends a comment
ping during silences, and stops on a stalled frame send, client disconnect or
server shutdown. Loom owns the encoded frames, the shape of the ping, the
send deadline, and closing the frames when the relay ends.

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
from sse_starlette.sse import SendTimeoutError
from starlette.requests import ClientDisconnect
from starlette.types import Message, Receive, Scope, Send

__all__ = ["EventStreamResponse"]

_SEND_TIMEOUT_SECONDS = 5.0


class EventStreamResponse(EventSourceResponse):
    """An SSE response relaying already-encoded frames, pinging during silences.

    Each frame is sent as one body message, unchanged, so a ping never splits
    one. The ping is the comment frame ``: ping``, every 15 s from the start of
    the stream (the library's default): well under the 30 s idle timeout of the
    common reverse proxies.

    The relay task closes frames suspended during a timed-out send, client
    disconnect or server shutdown. Frame generators must keep their cleanup
    bounded because the close is shielded from cancellation. Loom's run stream
    bounds its cleanup with the run's wind-down policy.

    Args:
        frames: Encoded frames, in order; exhaustion ends the stream.

    Example::

        return EventStreamResponse(stream_sse(events))
    """

    def __init__(self, frames: AsyncGenerator[bytes]) -> None:
        super().__init__(
            frames,
            ping_message_factory=partial(ServerSentEvent, comment="ping", sep="\n"),
            send_timeout=_SEND_TIMEOUT_SECONDS,
        )
        self._frames = frames

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the stream, reporting a broken connection as Starlette does.

        From ASGI 2.4 on, a send that fails with ``OSError``, a frame's or a
        ping's, raises ``ClientDisconnect``, as ``StreamingResponse`` does.
        A frame send timeout raises ``ClientDisconnect`` after relay cleanup.
        The server can then close the connection without another write to the
        stalled transport.
        """
        spec = scope.get("asgi", {}).get("spec_version", "2.0")
        if tuple(map(int, spec.split("."))) >= (2, 4):
            send = partial(self._send_or_disconnect, send)
        try:
            await super().__call__(scope, receive, send)
        except SendTimeoutError as exc:
            raise ClientDisconnect from exc

    async def _stream_response(self, send: Send) -> None:
        """Relay frames and close them in the relay task before it exits."""
        try:
            await super()._stream_response(send)
        finally:
            with CancelScope(shield=True):
                await self._frames.aclose()

    @staticmethod
    async def _send_or_disconnect(send: Send, message: Message) -> None:
        try:
            await send(message)
        except OSError as exc:
            raise ClientDisconnect from exc
