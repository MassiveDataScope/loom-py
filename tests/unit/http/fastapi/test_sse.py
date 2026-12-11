"""The SSE response: frames relayed unchanged, a ping in silences, frames closed at the end."""

from __future__ import annotations

import asyncio

from loom.http.fastapi.sse import EventStreamResponse
from tests.helpers.asgi import StreamingClient, http_scope
from tests.unit.http.fastapi.doubles import HeldFrames, StalledClient

_PING = b": ping\n\n"
_FIRST = b'event: text_delta\ndata: {"text":"first"}\n\n'
_SECOND = b'event: text_delta\ndata: {"text":"second"}\n\n'


class TestEventStreamResponse:
    async def test_pings_through_a_silence_then_relays_what_follows_in_order(self) -> None:
        """Each frame is one body message, the ping is ``: ping``, the end an empty body."""
        held = HeldFrames(before=(_FIRST,), after=(_SECOND,))
        response = EventStreamResponse(held.frames())
        response.ping_interval = 0.02
        client = StreamingClient(
            b"", leave=asyncio.Event(), on_frame=lambda chunk: chunk == _PING and held.release.set()
        )

        async with asyncio.timeout(1):
            await client.call(response, http_scope(method="POST"))

        bodies = [sent["body"] for sent in client.sent if sent["type"] == "http.response.body"]
        assert (bodies[:2], [body for body in bodies if body != _PING]) == (
            [_FIRST, _PING],
            [_FIRST, _SECOND, b""],
        )

    async def test_closes_the_frames_when_the_client_leaves_during_a_send(self) -> None:
        """A client gone mid-send leaves the frames suspended; the response closes them."""
        held = HeldFrames(before=(_FIRST, _SECOND), after=())

        async with asyncio.timeout(1):
            await StalledClient().call(
                EventStreamResponse(held.frames()), http_scope(method="POST")
            )

        assert held.closed is True
