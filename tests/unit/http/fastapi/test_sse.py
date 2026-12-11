"""The SSE response: frames relayed unchanged, a ping in silences, frames closed at the end."""

from __future__ import annotations

import asyncio

import pytest
from sse_starlette.sse import AppStatus
from starlette.requests import ClientDisconnect

from loom.http.fastapi.sse import EventStreamResponse
from loom.testing import make
from tests.helpers.asgi import StreamingClient, http_scope
from tests.unit.http.fastapi.doubles import BrokenPipeClient, HeldFrames, StalledClient

_PING = b": ping\n\n"
_FIRST = b'event: text_delta\ndata: {"text":"first"}\n\n'
_SECOND = b'event: text_delta\ndata: {"text":"second"}\n\n'


class TestEventStreamResponse:
    async def test_pings_through_a_silence_then_relays_what_follows_in_order(self) -> None:
        """Each frame is one body message, the ping ``: ping`` every 15 s, the end an empty body."""
        held = make(HeldFrames, before=(_FIRST,), after=(_SECOND,))
        response = EventStreamResponse(held.frames())
        production_interval = response.ping_interval
        response.ping_interval = 0.02
        client = StreamingClient(b"", leave=asyncio.Event(), on_frame=held.release_on_comment)

        async with asyncio.timeout(1):
            await client.call(response, http_scope(method="POST"))

        bodies = [sent["body"] for sent in client.sent if sent["type"] == "http.response.body"]
        assert (production_interval, bodies[:2], [body for body in bodies if body != _PING]) == (
            15,
            [_FIRST, _PING],
            [_FIRST, _SECOND, b""],
        )

    @pytest.mark.parametrize("shutdown", [False, True], ids=["disconnect", "shutdown"])
    async def test_completes_frame_cleanup_in_the_relay_task_when_a_send_is_cancelled(
        self, shutdown: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The relay task completes the awaited finalizer of frames suspended at a send."""
        held = make(HeldFrames, before=(_FIRST, _SECOND), after=())
        client = StalledClient()
        response = EventStreamResponse(held.frames())
        monkeypatch.setattr(AppStatus, "should_exit", False)

        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            tasks.create_task(client.call(response, http_scope(method="POST")))
            await client.stalled.wait()
            if shutdown:
                AppStatus.should_exit = True
            else:
                client.leave.set()

        assert held.yielded_by is not None
        assert held.closed_by is held.yielded_by

    async def test_send_oserror_surfaces_as_client_disconnect(self) -> None:
        held = make(HeldFrames, before=(_FIRST,), after=())
        client = BrokenPipeClient(b"", leave=asyncio.Event())
        scope = http_scope(method="POST", asgi={"spec_version": "2.4"})

        async with asyncio.timeout(1):
            with pytest.raises(ClientDisconnect):
                await client.call(EventStreamResponse(held.frames()), scope)
