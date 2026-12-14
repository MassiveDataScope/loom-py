"""Read 0.3 replies over HTTP and refuse replies with no usable answer."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

pytest.importorskip("a2a.client", reason="the A2A SDK is an optional extra")
from a2a.helpers import new_text_part
from a2a.types.a2a_pb2 import Artifact, StreamResponse, Task, TaskStatus

from loom.ai.engines.pydantic_ai._a2a import RemoteReplyError
from loom.ai.engines.pydantic_ai.extras.a2a import RemoteReply
from tests.helpers.a2a import CANARY, FAILED_TASK, NO_CONTENT, UNSUPPORTED_PART, A2AWire

RemoteAnswer = Callable[[dict[str, Any]], Awaitable[str]]

_A = A2AWire.text("a")
_EMPTY = A2AWire.text("")
_B = A2AWire.text("b")
_DATA = A2AWire.data(answer="42")


class TestRemoteReply:
    @pytest.mark.parametrize(
        ("reply", "expected"),
        [
            (A2AWire.message(_A), "a"),
            (A2AWire.message(_A, _EMPTY, _B), "a\n\nb"),
            (A2AWire.message(_DATA), '{"answer":"42"}'),
            (A2AWire.task([_A, _DATA]), 'a\n{"answer":"42"}'),
            (A2AWire.task([_A], [_DATA]), 'a\n{"answer":"42"}'),
            (A2AWire.task([_A, _EMPTY, _B]), "a\n\nb"),
            (A2AWire.task([_A], [_EMPTY], [_B]), "a\nb"),
            (A2AWire.task([A2AWire.data(result="hello")]), "hello"),
            (A2AWire.task([A2AWire.data(result=[1, 2])]), "[1.0,2.0]"),
            (A2AWire.task([A2AWire.data(result=7)]), "7.0"),
        ],
        ids=[
            "message-text",
            "message-empty-part",
            "message-data",
            "task-mixed-part",
            "task-mixed-artifacts",
            "task-empty-part",
            "task-empty-artifact",
            "wrapped-string",
            "wrapped-array",
            "wrapped-number",
        ],
    )
    async def test_reads_text_and_data_in_reply_order(
        self, remote_answer: RemoteAnswer, reply: dict[str, Any], expected: str
    ) -> None:
        assert await remote_answer(reply) == expected

    @pytest.mark.parametrize(
        ("data", "expected"),
        [
            (A2AWire.data(result="x", other=1), {"result": "x", "other": 1.0}),
            (A2AWire.data(count=3, ratio=0.5), {"count": 3.0, "ratio": 0.5}),
        ],
        ids=["result-with-another-key", "object-with-numbers"],
    )
    async def test_serializes_the_whole_object(
        self, remote_answer: RemoteAnswer, data: dict[str, Any], expected: dict[str, Any]
    ) -> None:
        answer = await remote_answer(A2AWire.task([data]))

        assert json.loads(answer, parse_int=str) == expected

    @pytest.mark.parametrize(
        ("reply", "reason"),
        [
            (A2AWire.task([A2AWire.text(CANARY)], state="failed"), FAILED_TASK),
            (
                A2AWire.task(state="input-required"),
                "the task is not completed: TASK_STATE_INPUT_REQUIRED",
            ),
            (A2AWire.task(state="working"), "the task is not completed: TASK_STATE_WORKING"),
            (A2AWire.task(state="unknown"), "the task is not completed: TASK_STATE_UNSPECIFIED"),
            (A2AWire.task(), NO_CONTENT),
            (A2AWire.task([_EMPTY, A2AWire.text(" ")]), NO_CONTENT),
            (
                A2AWire.task([{"kind": "file", "file": {"uri": "https://files.example/report"}}]),
                UNSUPPORTED_PART,
            ),
            (A2AWire.task([_A, {"kind": "file", "file": {"bytes": "aGk="}}]), UNSUPPORTED_PART),
        ],
        ids=[
            "failed",
            "input-required",
            "working",
            "unknown",
            "empty",
            "blank",
            "uri",
            "text-and-bytes",
        ],
    )
    async def test_refuses_unusable_wire_replies(
        self, remote_answer: RemoteAnswer, reply: dict[str, Any], reason: str
    ) -> None:
        with pytest.raises(RemoteReplyError) as failure:
            await remote_answer(reply)

        assert str(failure.value) == reason

    def test_refuses_an_unnamed_numeric_state(self) -> None:
        response = StreamResponse(
            task=Task(
                status=TaskStatus(state=99), artifacts=[Artifact(parts=[new_text_part(CANARY)])]
            )
        )

        with pytest.raises(
            RemoteReplyError, match="^the task is not completed: unknown task state$"
        ):
            RemoteReply.from_sdk([response])
