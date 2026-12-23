"""The SSE response: frames relayed unchanged, a ping in silences, frames closed at the end."""

from __future__ import annotations

import asyncio

import pytest
from sse_starlette.sse import AppStatus
from starlette.requests import ClientDisconnect
from uvicorn import Config
from uvicorn.protocols.http.h11_impl import H11Protocol
from uvicorn.server import ServerState

from loom.http.fastapi._sse import EventStreamResponse
from loom.testing import make
from tests.helpers.asgi import StalledClient, StreamingClient, http_scope
from tests.unit.http.fastapi.doubles import BrokenPipeClient, HeldFrames

_PING = b": ping\n\n"
_FIRST = b'event: text_delta\ndata: {"text":"first"}\n\n'
_SECOND = b'event: text_delta\ndata: {"text":"second"}\n\n'


class TestEventStreamResponse:
    def test_sets_a_five_second_frame_deadline(self) -> None:
        assert EventStreamResponse(make(HeldFrames).frames()).send_timeout == 5.0

    async def test_uvicorn_aborts_a_timed_out_stream_as_a_disconnect(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        response = EventStreamResponse(make(HeldFrames, before=(_FIRST,)).frames())
        response.send_timeout = 0.01
        protocol = H11Protocol(Config(response, log_config=None), ServerState(), {})
        closed = asyncio.Event()

        class PausedTransport(asyncio.Transport):
            def write(self, data: bytes) -> None:
                protocol.pause_writing()

            def close(self) -> None:
                closed.set()

        protocol.connection_made(PausedTransport())
        protocol.data_received(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        async with asyncio.timeout(2):
            await closed.wait()

        (error,) = [record for record in caplog.records if record.name == "uvicorn.error"]
        assert error.exc_info, error.getMessage()
        assert error.exc_info[0] is ClientDisconnect, error.getMessage()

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
                monkeypatch.setattr(AppStatus, "should_exit", True)
            else:
                client.leave.set()

        assert held.closed_by is not None
        assert held.closed_by is held.yielded_by

    @pytest.mark.parametrize(
        ("before", "spec_version", "raised"),
        [
            ((_FIRST,), "2.4", ClientDisconnect),
            ((), "2.4", ClientDisconnect),
            ((_FIRST,), "2.3", BrokenPipeError),
        ],
        ids=["frame", "ping", "before-asgi-2.4"],
    )
    async def test_a_broken_send_raises_what_starlette_raises(
        self, before: tuple[bytes, ...], spec_version: str, raised: type[BaseException]
    ) -> None:
        held = make(HeldFrames, before=before, after=())
        response = EventStreamResponse(held.frames())
        response.ping_interval = 0.02
        client = BrokenPipeClient(b"", leave=asyncio.Event())
        scope = http_scope(method="POST", asgi={"spec_version": spec_version})

        async with asyncio.timeout(1):
            with pytest.RaisesGroup(raised, allow_unwrapped=True, flatten_subgroups=True):
                await client.call(response, scope)
