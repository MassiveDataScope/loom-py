"""Read 0.3 replies over HTTP and refuse replies with no usable answer."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

pytest.importorskip("a2a.client", reason="the A2A SDK is an optional extra")
from a2a.helpers import new_text_part
from a2a.types.a2a_pb2 import Artifact, StreamResponse, Task, TaskStatus

from loom.ai.engines.pydantic_ai._a2a import RemoteReplyError, RemoteTransportError
from loom.ai.engines.pydantic_ai.extras.a2a import RemoteAgent, RemoteReply
from loom.core.config.errors import ConfigError
from loom.testing import make
from tests.helpers.a2a import (
    CANARY,
    CARD_UNAUTHORIZED,
    CONNECTION_REFUSED,
    FAILED_TASK,
    HTTP_STATUS,
    NO_CONTENT,
    UNSUPPORTED_PART,
    A2AWire,
    a2a_capability,
)
from tests.helpers.a2a_sdk import A2AStub

_A = A2AWire.text("a")
_EMPTY = A2AWire.text("")
_B = A2AWire.text("b")
_DATA = A2AWire.data(answer="café")


class TestRemoteReply:
    @pytest.mark.parametrize(
        ("reply", "expected"),
        [
            (A2AWire.message(_A), "a"),
            (A2AWire.message(_A, _EMPTY, _B), "a\n\nb"),
            (A2AWire.message(_DATA), '{"answer":"café"}'),
            (A2AWire.task([_A, _DATA]), 'a\n{"answer":"café"}'),
            (A2AWire.task([_A], [_DATA]), 'a\n{"answer":"café"}'),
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
        self, reply: dict[str, Any], expected: str
    ) -> None:
        assert await A2AStub.answer(reply) == expected

    @pytest.mark.parametrize(
        ("data", "expected"),
        [
            (A2AWire.data(result="x", other=1), {"result": "x", "other": 1.0}),
            (A2AWire.data(count=3, ratio=0.5), {"count": 3.0, "ratio": 0.5}),
        ],
        ids=["result-with-another-key", "object-with-numbers"],
    )
    async def test_serializes_the_whole_object(
        self, data: dict[str, Any], expected: dict[str, Any]
    ) -> None:
        answer = await A2AStub.answer(A2AWire.task([data]))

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
    async def test_refuses_unusable_wire_replies(self, reply: dict[str, Any], reason: str) -> None:
        with pytest.raises(RemoteReplyError) as failure:
            await A2AStub.answer(reply)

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

    def test_refuses_a_response_without_message_or_task(self) -> None:
        response = StreamResponse()

        with pytest.raises(RemoteReplyError) as failure:
            RemoteReply.from_sdk([response])

        assert str(failure.value) == NO_CONTENT


class TestRemoteTransportError:
    @pytest.mark.parametrize(
        ("stub", "expected"),
        [
            (A2AStub(card_status=401), CARD_UNAUTHORIZED),
            (A2AStub(failure=httpx.ConnectError(CANARY)), CONNECTION_REFUSED),
        ],
        ids=["http-status", "connection-failure"],
    )
    async def test_fields_include_only_an_actual_integer_status(
        self, stub: A2AStub, expected: dict[str, Any]
    ) -> None:
        agent = make(RemoteAgent, capability=a2a_capability(), transport=stub.transport())
        with pytest.raises(RemoteTransportError) as failure:
            await agent.answer("hello")

        fields = failure.value.fields()
        assert (
            failure.value.__cause__,
            failure.value.__context__,
            fields,
            type(fields.get(HTTP_STATUS)),
        ) == (None, None, expected, type(expected.get(HTTP_STATUS)))


class TestRemoteAgent:
    @pytest.mark.parametrize(
        ("include", "exclude", "skills", "message"),
        [
            pytest.param(
                ("forecast",),
                (),
                (CANARY,),
                "the card advertises nothing matching the granted skills: forecast",
                id="include-unmatched",
            ),
            pytest.param(
                (),
                ("*",),
                ("pricing", "forecast"),
                "the card advertises no skill matching the granted filter",
                id="exclude-all",
            ),
        ],
    )
    async def test_rejects_a_card_without_a_granted_skill(
        self,
        include: tuple[str, ...],
        exclude: tuple[str, ...],
        skills: tuple[str, ...],
        message: str,
    ) -> None:
        agent = make(
            RemoteAgent,
            capability=a2a_capability(include=include, exclude=exclude),
            transport=A2AStub(skills=skills).transport(),
        )

        with pytest.raises(ConfigError) as failure:
            async with agent.session():
                pass

        assert str(failure.value) == message

    async def test_accepts_a_card_when_a_granted_glob_selects_a_subset(self) -> None:
        agent = make(
            RemoteAgent,
            capability=a2a_capability(include=("forecast_*",)),
            transport=A2AStub(skills=("forecast_eu", "pricing")).transport(),
        )

        async with agent.session() as session:
            assert session is not None
