"""Delegate through the calling engine to a 0.3 endpoint or an HTTP stub."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any

import httpx
import pytest

pytest.importorskip("a2a.client", reason="the A2A SDK is an optional extra")

from loom.ai.abc import ErrorEvent, FinalEvent
from loom.ai.compiler import CompiledA2ACapability
from loom.ai.engines.pydantic_ai._a2a import RemoteSender, RemoteTransportError
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.core.logger.formats import JsonFormatter
from loom.testing import make
from tests.helpers.a2a import (
    CANARY,
    FAILED_TASK,
    REMOTE_URL,
    A2ASender,
    A2AStub,
    A2AWire,
    CallerTransport,
    LookalikeError,
    LookalikeSender,
)
from tests.helpers.agent_apps import AgentAppFactory
from tests.helpers.agents import AGENT
from tests.helpers.ai import DEFAULT_USAGE, ScriptedEngine

from .conftest import Delegation

_UNREACHABLE = "loom.ai.tool_remote_agent_unreachable"
_UNUSABLE = "loom.ai.tool_remote_agent_reply_unusable"
_STATUS = "http.response.status_code"
_SDK_RPC_ERROR = "a2a.utils.errors.InternalError"
_LOOKALIKE = "tests.helpers.a2a.LookalikeError"
_NO_REPLY = "tool 'a2a_market': the remote agent returned no usable reply"
_RPC_ERROR = {"error": {"code": -32603, "message": CANARY}}
_MALFORMED = {"result": A2AWire.task(state=CANARY)}
_CARD_UNAUTHORIZED = {"error.type": "httpx.HTTPStatusError", _STATUS: 401}
_CONNECTION_REFUSED = {"error.type": "httpx.ConnectError"}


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
        delegation: Delegation,
        output: object,
        expected: str,
    ) -> None:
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
        delegation: Delegation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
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
        ("sender", "fields"),
        [
            (
                A2ASender(A2AStub(card_status=401).transport()),
                _CARD_UNAUTHORIZED,
            ),
            (
                A2ASender(A2AStub(failure=httpx.ConnectError(CANARY)).transport()),
                _CONNECTION_REFUSED,
            ),
            (
                A2ASender(A2AStub(failure=LookalikeError(CANARY)).transport()),
                {"error.type": _LOOKALIKE},
            ),
            (LookalikeSender(), {"error.type": _LOOKALIKE}),
        ],
        ids=["card-401", "connection-refused", "http-lookalike", "sender-lookalike"],
    )
    async def test_logs_only_safe_facts_when_transport_fails(
        self,
        delegation: Delegation,
        caplog: pytest.LogCaptureFixture,
        sender: RemoteSender,
        fields: dict[str, Any],
    ) -> None:
        with pytest.raises(AgentRunError) as failure:
            await delegation.run(sender)

        assert (
            failure.value.code,
            delegation.model.tool_returns,
            self._fields(caplog, _UNREACHABLE),
        ) == (AgentRunErrorCode.TOOL_UNAVAILABLE, [], fields)

    @pytest.mark.parametrize(
        ("stub", "event", "code", "fields"),
        [
            (
                A2AStub(payload=_RPC_ERROR),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                {"error.type": _SDK_RPC_ERROR},
            ),
            (
                A2AStub(payload=_MALFORMED),
                _UNREACHABLE,
                AgentRunErrorCode.TOOL_UNAVAILABLE,
                {"error.type": "pydantic_core._pydantic_core.ValidationError"},
            ),
            (
                A2AStub(payload={"result": A2AWire.task([A2AWire.text(CANARY)], state="failed")}),
                _UNUSABLE,
                AgentRunErrorCode.TOOL_CALL_FAILED,
                {"loom.reason": FAILED_TASK},
            ),
        ],
        ids=["rpc-error", "malformed-result", "failed-task"],
    )
    async def test_does_not_expose_untrusted_reply_bytes_on_failure(
        self,
        delegation: Delegation,
        caplog: pytest.LogCaptureFixture,
        stub: A2AStub,
        event: str,
        code: AgentRunErrorCode,
        fields: dict[str, str],
    ) -> None:
        with pytest.raises(AgentRunError) as failure:
            await delegation.run(A2ASender(stub.transport()))

        record = self._warning(caplog, event)
        assert (
            failure.value.code,
            delegation.model.tool_returns,
            record.exc_info,
            self._fields(caplog, event),
            CANARY in str(failure.value),
            CANARY in JsonFormatter().format(record),
            CANARY in caplog.text,
        ) == (code, [], None, fields, False, False, False)

    async def test_a_failed_task_reports_the_named_error(self, delegation: Delegation) -> None:
        stub = A2AStub(payload={"result": A2AWire.task(state="failed")})

        with pytest.raises(AgentRunError) as failure:
            await delegation.run(A2ASender(stub.transport()))

        assert str(failure.value) == _NO_REPLY

    @pytest.mark.parametrize(
        "payload",
        [_RPC_ERROR, _MALFORMED],
        ids=["rpc-error", "malformed-result"],
    )
    async def test_the_public_transport_error_has_no_exception_chain(
        self, delegation: Delegation, payload: dict[str, Any]
    ) -> None:
        with pytest.raises(AgentRunError) as failure:
            await delegation.run(A2ASender(A2AStub(payload=payload).transport()))

        assert (failure.value.__cause__, failure.value.__context__) == (None, None)

    @staticmethod
    def _warning(caplog: pytest.LogCaptureFixture, event: str) -> logging.LogRecord:
        (record,) = (record for record in caplog.records if record.getMessage() == event)
        return record

    @classmethod
    def _fields(cls, caplog: pytest.LogCaptureFixture, event: str) -> dict[str, Any]:
        log = json.loads(JsonFormatter().format(cls._warning(caplog, event)))
        assert log["loom.ai.tool"] == "a2a_market"
        return {key: log[key] for key in ("error.type", _STATUS, "loom.reason") if key in log}


class TestRemoteTransportError:
    @pytest.mark.parametrize(
        ("stub", "expected", "status_type"),
        [
            (A2AStub(card_status=401), _CARD_UNAUTHORIZED, int),
            (A2AStub(failure=httpx.ConnectError(CANARY)), _CONNECTION_REFUSED, type(None)),
        ],
        ids=["http-status", "connection-failure"],
    )
    async def test_fields_include_only_an_actual_integer_status(
        self, stub: A2AStub, expected: dict[str, Any], status_type: type
    ) -> None:
        grant = make(CompiledA2ACapability, agent="market", url=REMOTE_URL)
        with pytest.raises(RemoteTransportError) as failure:
            await A2ASender(stub.transport())(grant, "hello")

        fields = failure.value.fields()
        assert (fields, type(fields.get(_STATUS))) == (expected, status_type)
