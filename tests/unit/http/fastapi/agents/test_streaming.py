"""SSE projection of the agent event stream: frames, end, failure, cancellation (T074, T092).

The wire contract is ``specs/001-ai-agent-layer/contracts/http-sse.md``: five
event names, fixed payload field names, exactly one terminal frame, ``usage``
only on ``final`` and no work surviving a cancelled consumer. The events and
their usage are built field by field because every field is asserted against
the frame bytes: the constructor is the claim.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

from loom.ai.abc import (
    AgentEvent,
    AgentUsage,
    ErrorEvent,
    FinalEvent,
    TextDeltaEvent,
    ToolCallEvent,
    ToolResultEvent,
)
from loom.ai.errors import AgentRunErrorCode
from loom.ai.event import AiEvent
from loom.http.fastapi.agents.streaming import encode_sse_event, stream_sse
from loom.http.fastapi.sse import EventStreamResponse
from loom.testing import make
from tests.helpers.ai import EventReplay, ScriptedEngine, TimeoutWithContext
from tests.helpers.loggers import CapturedLog
from tests.helpers.sse import SseBody
from tests.unit.http.fastapi.agents.doubles import HeldReplay, MidStreamCancel, ResponseBody

_USAGE = AgentUsage(
    input_tokens=1840,
    output_tokens=412,
    requests=3,
    duration_ms=5210,
    cache_read_tokens=1200,
    cache_write_tokens=64,
    tool_calls=2,
    cost=Decimal("0.0413"),
    details={"reasoning_tokens": 96},
)

_FINAL_FRAME = (
    b'event: final\ndata: {"output":{"answer":"42"},"usage":{"input_tokens":1840,'
    b'"output_tokens":412,"requests":3,"duration_ms":5210,"cache_read_tokens":1200,'
    b'"cache_write_tokens":64,"tool_calls":2,"cost":"0.0413",'
    b'"details":{"reasoning_tokens":96}},"interaction_id":null,"hook_result":null}\n\n'
)

_FRAMES: list[tuple[AgentEvent, bytes]] = [
    (TextDeltaEvent(text="Demand rose "), b'event: text_delta\ndata: {"text":"Demand rose "}\n\n'),
    (
        ToolCallEvent(tool="sales:velocity", call_id="c1", arguments={"segment": "scooter"}),
        b'event: tool_call\ndata: {"tool":"sales:velocity","call_id":"c1",'
        b'"arguments":{"segment":"scooter"}}\n\n',
    ),
    (
        ToolResultEvent(call_id="c1", ok=True, summary="142 rows"),
        b'event: tool_result\ndata: {"call_id":"c1","ok":true,"summary":"142 rows"}\n\n',
    ),
    (
        ErrorEvent(code=AgentRunErrorCode.PROVIDER_RATE_LIMITED, message="rate limited"),
        b'event: error\ndata: {"code":"PROVIDER_RATE_LIMITED","message":"rate limited",'
        b'"interaction_id":null}\n\n',
    ),
    (FinalEvent(output={"answer": "42"}, usage=_USAGE), _FINAL_FRAME),
    (
        make(FinalEvent, output={"answer": "42"}, usage=_USAGE, messages=b"[]"),
        _FINAL_FRAME,
    ),
    (
        make(
            FinalEvent,
            output={"answer": "42"},
            usage=_USAGE,
            interaction_id="a" * 32,
            hook_result={"triage_id": "t-1"},
        ),
        b'event: final\ndata: {"output":{"answer":"42"},"usage":{"input_tokens":1840,'
        b'"output_tokens":412,"requests":3,"duration_ms":5210,"cache_read_tokens":1200,'
        b'"cache_write_tokens":64,"tool_calls":2,"cost":"0.0413",'
        b'"details":{"reasoning_tokens":96}},"interaction_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
        b'"hook_result":{"triage_id":"t-1"}}\n\n',
    ),
    (
        ErrorEvent(
            code=AgentRunErrorCode.HOOK_FAILED, message="hook failed", interaction_id="b" * 32
        ),
        b'event: error\ndata: {"code":"HOOK_FAILED","message":"hook failed",'
        b'"interaction_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}\n\n',
    ),
]
_FRAME_IDS = [
    "text_delta",
    "tool_call",
    "tool_result",
    "error",
    "final",
    "final-with-messages",
    "final-with-id-and-hook-result",
    "error-with-id",
]

_DELTA = TextDeltaEvent(text="a")

_FAILING_RUN = EventReplay(
    (TextDeltaEvent(text="Demand rose "),), RuntimeError("provider exploded")
)
"""A run that sends one delta, then fails after the status line is gone."""


class TestFrameFormat:
    """Every frame is the published bytes: the event's name line and its wire payload only."""

    @pytest.mark.parametrize(("event", "frame"), _FRAMES, ids=_FRAME_IDS)
    def test_encodes_the_published_frame(self, event: AgentEvent, frame: bytes) -> None:
        """No ``type`` tag and no ``messages`` in the data; ``usage`` only on ``final``."""
        assert encode_sse_event(event) == frame


class TestTermination:
    """Exactly one terminal frame per stream, and nothing after it (SC-011)."""

    @pytest.mark.parametrize(
        ("terminal", "names"),
        [
            (FinalEvent(output={"answer": "42"}, usage=_USAGE), ["text_delta", "final"]),
            (
                ErrorEvent(code=AgentRunErrorCode.PROVIDER_UNAVAILABLE, message="down"),
                ["text_delta", "error"],
            ),
        ],
        ids=["final", "error"],
    )
    async def test_ends_at_the_single_terminal_frame(
        self, terminal: AgentEvent, names: list[str]
    ) -> None:
        body = await SseBody.from_stream(stream_sse(aiter(EventReplay((_DELTA, terminal, _DELTA)))))

        assert body.names() == names


class TestInBandFailure:
    """A failure after the first byte can only travel in-band (FR-032)."""

    async def test_ends_with_an_error_frame_when_it_fails_after_the_first_delta(self) -> None:
        body = await SseBody.from_stream(stream_sse(aiter(_FAILING_RUN)))

        assert body.names() == ["text_delta", "error"]

    async def test_logs_the_failure_with_its_exception(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        await SseBody.from_stream(stream_sse(aiter(_FAILING_RUN)))

        assert CapturedLog(caplog).exception_types(AiEvent.STREAM_FAILED) == [RuntimeError]

    async def test_the_error_frame_keeps_the_code_of_a_run_error_subclass(self) -> None:
        """The HTTP encoding keeps the code a deployment subclass carries."""
        failing = EventReplay((_DELTA,), TimeoutWithContext("sql_analytics"))

        body = await SseBody.from_stream(stream_sse(aiter(failing)))

        assert body.frame("error")["code"] == "TOOL_TIMEOUT"


class TestResponse:
    """The response relays each frame unchanged and pings with a comment frame in silences."""

    async def test_pings_through_a_silence_then_relays_what_follows_in_order(self) -> None:
        """Each frame is one body message; the ping is ``: ping``; the end is an empty body."""
        run = HeldReplay(
            before=(TextDeltaEvent(text="first"),),
            after=(
                TextDeltaEvent(text="second"),
                FinalEvent(output={"answer": "42"}, usage=_USAGE),
            ),
        )
        response = EventStreamResponse(stream_sse(aiter(run)))
        response.ping_interval = 0.02
        body = ResponseBody(pings_wanted=2)

        async with asyncio.timeout(1):
            served = asyncio.create_task(
                response({"type": "http"}, ResponseBody.never_disconnects, body)
            )
            await body.pinged.wait()
            run.release.set()
            await served

        assert body.chunks == [
            b'event: text_delta\ndata: {"text":"first"}\n\n',
            b": ping\n\n",
            b": ping\n\n",
            b'event: text_delta\ndata: {"text":"second"}\n\n',
            _FINAL_FRAME,
            b"",
        ]


class TestCancellation:
    """Cancelling the consumer cancels the run and leaves nothing behind (T092, FR-033)."""

    async def test_stops_the_run_and_leaves_no_task_when_the_consumer_is_cancelled(
        self, hanging_engine: ScriptedEngine, cancel_mid_stream: MidStreamCancel
    ) -> None:
        """The engine sees ``CancelledError``, no task survives, and nothing more is sent."""
        survivors = await cancel_mid_stream(hanging_engine)

        assert (hanging_engine.cancel_count, survivors, hanging_engine.emitted) == (
            1,
            set(),
            [TextDeltaEvent(text="first")],
        )
