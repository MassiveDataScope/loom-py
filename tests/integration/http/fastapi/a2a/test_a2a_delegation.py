"""Delegate through the calling engine to a 0.3 endpoint or an HTTP stub."""

from __future__ import annotations

import json
import logging
import traceback
from collections.abc import Mapping
from typing import Any

import httpx
import pytest

pytest.importorskip("a2a.client", reason="the A2A SDK is an optional extra")

from loom.ai.abc import ErrorEvent, FinalEvent
from loom.ai.compiler import CompiledA2ACapability
from loom.ai.engines.pydantic_ai._a2a import RemoteReplyError, RemoteSender
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.core.logger.formats import JsonFormatter
from loom.testing import make
from tests.helpers.a2a import (
    CANARY,
    CARD_UNAUTHORIZED,
    CONNECTION_REFUSED,
    FAILED_TASK,
    HTTP_STATUS,
    NO_CONTENT,
    A2AWire,
    CallerTransport,
    Delegation,
    LookalikeError,
    LookalikeSender,
)
from tests.helpers.a2a_sdk import A2ASender, A2AStub
from tests.helpers.agent_apps import AgentAppFactory
from tests.helpers.agents import AGENT
from tests.helpers.ai import DEFAULT_USAGE, ScriptedEngine

_UNREACHABLE = "loom.ai.tool_remote_agent_unreachable"
_UNUSABLE = "loom.ai.tool_remote_agent_reply_unusable"
_SDK_RPC_ERROR = "a2a.utils.errors.InternalError"
_LOOKALIKE = "tests.helpers.a2a.LookalikeError"
_UNAVAILABLE = "tool 'a2a_market': the remote agent is unavailable"
_NO_REPLY = "tool 'a2a_market': the remote agent returned no usable reply"
_RPC_ERROR = {"error": {"code": -32603, "message": CANARY}}
_MALFORMED = {"result": A2AWire.task(state=CANARY)}


class ChainedRefusalSender:
    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        raise RemoteReplyError(NO_CONTENT) from ValueError(CANARY)


class TestDelegation:
    @pytest.mark.parametrize(
        ("output", "expected"),
        [({"answer": "42"}, '{"answer":"42"}'), ("hello", "hello"), ([1, 2], "[1.0,2.0]")],
        ids=["object", "string", "array"],
    )
    async def test_passes_a_real_endpoints_answer_to_the_model(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        served_grant: CompiledA2ACapability,
        output: object,
        expected: str,
    ) -> None:
        delegation = Delegation()
        remote = ScriptedEngine(script=(make(FinalEvent, output=output, usage=DEFAULT_USAGE),))
        async with agent_app(engines={AGENT: remote}) as served:
            await delegation.run(
                A2ASender(CallerTransport(served.app, caller_headers)), served_grant
            )

        assert (delegation.model.tool_returns, remote.stream_count) == ([expected], 1)

    async def test_a_remote_run_failure_is_an_unavailable_delegation(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        served_grant: CompiledA2ACapability,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        delegation = Delegation()
        remote = ScriptedEngine(
            script=(make(ErrorEvent, code=AgentRunErrorCode.TOOL_TIMEOUT, message="remote failed"),)
        )
        async with agent_app(engines={AGENT: remote}) as served:
            sender = A2ASender(CallerTransport(served.app, caller_headers))
            with pytest.raises(AgentRunError) as failure:
                await delegation.run(sender, served_grant)

        assert (
            failure.value.code,
            delegation.model.tool_returns,
            self._fields(caplog, _UNREACHABLE),
        ) == (AgentRunErrorCode.TOOL_UNAVAILABLE, [], {"error.type": _SDK_RPC_ERROR})

    @pytest.mark.parametrize(
        ("sender", "event", "code", "fields", "message"),
        [
            (
                A2AStub(card_status=401).sender(),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                CARD_UNAUTHORIZED,
                _UNAVAILABLE,
            ),
            (
                A2AStub(failure=httpx.ConnectError(CANARY)).sender(),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                CONNECTION_REFUSED,
                _UNAVAILABLE,
            ),
            (
                A2AStub(failure=LookalikeError(CANARY)).sender(),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                {"error.type": _LOOKALIKE},
                _UNAVAILABLE,
            ),
            (
                LookalikeSender(),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                {"error.type": _LOOKALIKE},
                _UNAVAILABLE,
            ),
            (
                A2AStub(payload=_RPC_ERROR).sender(),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                {"error.type": _SDK_RPC_ERROR},
                _UNAVAILABLE,
            ),
            (
                A2AStub(payload=_MALFORMED).sender(),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                {"error.type": "pydantic_core._pydantic_core.ValidationError"},
                _UNAVAILABLE,
            ),
            (
                A2AStub(
                    payload={"result": A2AWire.task([A2AWire.text(CANARY)], state="failed")}
                ).sender(),
                _UNUSABLE,
                AgentRunErrorCode.TOOL_CALL_FAILED,
                {"loom.reason": FAILED_TASK},
                _NO_REPLY,
            ),
            (
                ChainedRefusalSender(),
                _UNUSABLE,
                AgentRunErrorCode.TOOL_CALL_FAILED,
                {"loom.reason": NO_CONTENT},
                _NO_REPLY,
            ),
        ],
        ids=[
            "card-401",
            "connection-refused",
            "http-lookalike",
            "sender-lookalike",
            "rpc-error",
            "malformed-result",
            "failed-task",
            "chained-refusal",
        ],
    )
    async def test_does_not_expose_untrusted_reply_bytes_on_failure(
        self,
        caplog: pytest.LogCaptureFixture,
        sender: RemoteSender,
        event: str,
        code: AgentRunErrorCode,
        fields: dict[str, str],
        message: str,
    ) -> None:
        delegation = Delegation()
        with pytest.raises(AgentRunError) as failure:
            await delegation.run(sender)

        warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
        assert (
            failure.value.code,
            delegation.model.tool_returns,
            CANARY in "".join(traceback.format_exception(failure.value)),
            all(record.exc_info is None for record in warnings),
            self._fields(caplog, event),
            str(failure.value),
            any(CANARY in JsonFormatter().format(record) for record in warnings),
            CANARY in caplog.text,
        ) == (
            code,
            [],
            False,
            True,
            fields,
            message,
            False,
            False,
        )

    @staticmethod
    def _warning(caplog: pytest.LogCaptureFixture, event: str) -> logging.LogRecord:
        (record,) = (record for record in caplog.records if record.getMessage() == event)
        return record

    @classmethod
    def _fields(cls, caplog: pytest.LogCaptureFixture, event: str) -> dict[str, Any]:
        log = json.loads(JsonFormatter().format(cls._warning(caplog, event)))
        assert log["loom.ai.tool"] == "a2a_market"
        return {key: log[key] for key in ("error.type", HTTP_STATUS, "loom.reason") if key in log}
