"""The server-sent-events wire every streaming surface writes (:mod:`loom.http.sse`)."""

from __future__ import annotations

import asyncio
from contextlib import aclosing

import pytest

from loom.http.sse import HeartbeatStream, ServerSentEvent
from tests.unit.http.doubles import HeldFrames


class TestServerSentEvent:
    @pytest.mark.parametrize(
        ("event", "frame"),
        [
            pytest.param(
                ServerSentEvent({"text": "hi"}, name="text_delta"),
                b'event: text_delta\ndata: {"text":"hi"}\n\n',
                id="named",
            ),
            pytest.param(ServerSentEvent({"id": 7}), b'data: {"id":7}\n\n', id="unnamed"),
        ],
    )
    def test_encodes_the_name_line_only_when_named(
        self, event: ServerSentEvent, frame: bytes
    ) -> None:
        assert event.encode() == frame


class TestHeartbeatStream:
    """Comment frames keep a silent stream alive without a background task."""

    async def test_relays_the_frames_in_order_when_there_is_no_silence(
        self, held_frames: HeldFrames
    ) -> None:
        held_frames.release.set()

        sent = [frame async for frame in HeartbeatStream(aiter(held_frames), heartbeat_ms=1000)]

        assert sent == [b"one", b"two"]

    async def test_emits_a_ping_per_silence_while_the_frames_are_held(
        self, held_frames: HeldFrames
    ) -> None:
        """Every silence of ``heartbeat_ms`` is one comment frame, well within half a second."""
        async with (
            aclosing(aiter(HeartbeatStream(aiter(held_frames), heartbeat_ms=1))) as stream,
            asyncio.timeout(0.5),
        ):
            pings = [await anext(stream), await anext(stream)]

        assert pings == [b": ping\n\n", b": ping\n\n"]
