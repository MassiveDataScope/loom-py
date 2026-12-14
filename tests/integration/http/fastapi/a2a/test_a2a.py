"""Inbound A2A surface: card, JSON-RPC methods and streaming parity (T135, T136).

Drives :class:`A2AExposure` over a live :class:`AgentHost` backed by
scripted engines, asserting ``specs/001-ai-agent-layer/contracts/a2a.md``:
the published card validates against the A2A SDK, the streamed events are the
same union the HTTP surface projects (FR-039a), the capability wiring never
reaches the wire (FR-030a), unsupported methods answer a named JSON-RPC error,
and only the card is anonymous (FR-041b).

The application is wired with the real
:class:`~loom.http.auth.middleware.AuthenticationMiddleware`, so the exclusion
``A2AExposure.mount_on`` registers is exercised end to end instead of simulated.
Nothing here touches the network: engines replay a script and every request
goes through an in-process ASGI transport.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Callable, Mapping
from typing import Any, cast

import msgspec
import pytest
from a2a.client import A2ACardResolver, ClientConfig, ClientFactory
from a2a.compat.v0_3.types import AgentCard
from a2a.helpers import new_text_message
from a2a.types.a2a_pb2 import Role, SendMessageRequest
from fastapi import FastAPI
from google.protobuf.json_format import MessageToDict
from starlette.middleware import Middleware
from starlette.types import ASGIApp

from loom.ai.a2a.card import card_path
from loom.ai.abc import (
    AgentEvent,
    Conversation,
    ErrorEvent,
    FinalEvent,
    HealthState,
    HealthStatus,
    TextDeltaEvent,
    ToolCallEvent,
    ToolResultEvent,
)
from loom.ai.compiler import AgentPlan
from loom.ai.config import A2AConfig
from loom.ai.errors import (
    AgentCompilationError,
    AgentErrorCode,
    AgentRunError,
    AgentRunErrorCode,
)
from loom.ai.event import AiEvent, AiKey
from loom.core.config.errors import ConfigError
from loom.core.identity import ANONYMOUS, Identity
from loom.core.log_names import LogField
from loom.core.model.redaction import Dsn
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.http.asgi import BodyTooLarge
from loom.http.auth.jwt import INVALID_TOKEN_CHALLENGE, JwtAuthenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.a2a.server import A2AExposure
from loom.http.fastapi.agents.transport import TransportError
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.testing import make
from loom.testing.jwt_auth import jwt_test_auth
from tests.helpers.agent_apps import (
    A2A_BASE_URL,
    A2A_PREFIX,
    AGENTS_PREFIX,
    A2AMessage,
    A2ASurface,
    AgentAppFactory,
    AgentHostFactory,
    AgentsSurface,
)
from tests.helpers.agents import (
    ACTIVE_ENDPOINT,
    AGENT,
    LOAD_HISTORY,
    OPEN_STATE_SHAPE,
    RECORD_TURN_HOOK,
    AppraisalModel,
    AppraisalStruct,
    ConversationRecorder,
    RecordingDepsFactory,
    RecordingScriptedEngine,
    plan_with_output,
    scripted_plan,
)
from tests.helpers.ai import (
    DEFAULT_OUTPUT,
    DEFAULT_USAGE,
    ScriptedEngine,
    StubDepsFactory,
    make_ai_config,
)
from tests.helpers.asgi import AnotherRequestsRefusal, RaisingReceive, StreamingClient, http_scope
from tests.helpers.authenticators import SUBJECT_HEADER, HeaderAuthenticator
from tests.helpers.lifecycle import EventCollector
from tests.helpers.loggers import CapturedLog
from tests.helpers.openapi import AppSurface
from tests.helpers.sse import SseBody

# Distinctive strings the redaction assertions look for: none of them may ever
# reach an external caller (FR-030a).
_SECRET_TOOL = "reporting_warehouse_query"
_SECRET_ARGUMENT = "SELECT margin FROM internal_pricing"
_SECRET_SUMMARY = "17 rows from internal_pricing"

# Failure texts an external caller must never see: the first is the shape
# ``AgentRunError`` carries (capability key plus budget), the second the shape
# an unhandled exception carries (file path and DSN).
_FAILING_CODE = AgentRunErrorCode.TOOL_TIMEOUT
_RUN_CANARY = "tool 'usecase_pricing.recalculate' exceeded tool_timeout_ms (5000)"
_FAILING_SCRIPT = (make(ErrorEvent, code=_FAILING_CODE, message=_RUN_CANARY),)
"""A run that fails with the timeout code, its message carrying the canary."""
_TOOL_SCRIPT = (
    make(TextDeltaEvent, text="Demand rose "),
    make(ToolCallEvent, tool=_SECRET_TOOL, call_id="call-1", arguments={"query": _SECRET_ARGUMENT}),
    make(ToolResultEvent, call_id="call-1", ok=True, summary=_SECRET_SUMMARY),
    make(FinalEvent, output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE),
)
"""A run exercising every member of the event union."""
_CATCH_ALL_CANARY = "/srv/loom/secrets.yaml: clickhouse://root:hunter2@analytics.internal"

_RPC = b'{"jsonrpc":"2.0","id":7,'
_BAD_ENVELOPE = (
    "'jsonrpc' must be '2.0', 'method' a non-empty string and 'id' a string or an integer"
)
_SCHEMA_MISMATCH = "does not match the A2A 0.3 message schema"
_TEXT = {"kind": "text", "text": "hello"}
_DATA = {"kind": "data", "data": {"a": 1}}
_FILE = {"kind": "file", "file": {"uri": "https://example.com/note", "mimeType": "text/plain"}}
_CANARY = "private-role-value"


class ExplodingEngine:
    """Engine double whose stream fails with an exception nothing anticipates.

    Its message carries the shapes an unhandled exception typically leaks, so
    the catch-all's redaction is observable end to end rather than asserted on
    a stub error string.
    """

    def run_stream(
        self,
        prompt: str,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> Any:
        """Return a stream whose entry raises before any event exists."""
        del prompt, identity, conversation, state
        return _FailingStream()

    async def run(
        self,
        prompt: str,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> object:
        """Fail the same way the stream does; the host drives the stream."""
        del prompt, identity, conversation, state
        raise RuntimeError(_CATCH_ALL_CANARY)

    async def health(self) -> HealthStatus:
        """Report a healthy engine: the failure is per run, not per probe."""
        return HealthStatus(status=HealthState.OK)


class _FailingStream:
    """Engine session whose entry raises, like a broken provider connection."""

    async def __aenter__(self) -> AsyncIterator[AgentEvent]:
        raise RuntimeError(_CATCH_ALL_CANARY)

    async def __aexit__(self, *exc_info: object) -> None:
        return None


class TestCard:
    """The published card is a valid A2A card and says nothing about the wiring."""

    async def test_validates_against_the_sdk_when_it_publishes_the_card(
        self, agent_app: AgentAppFactory
    ) -> None:
        """T135: the served card validates against the A2A SDK's own model.

        ``a2a.compat.v0_3.types.AgentCard`` is the pydantic model of the SDK's
        JSON representation, validating the exact camelCase document served on
        the wire.  ``a2a.utils.parse_agent_card`` is deliberately not used: it
        goes through protobuf and rewrites legacy 0.3 fields, so a card could
        "pass" only because the parser edited it first.
        """
        async with agent_app() as served:
            response = await served.client.get(card_path(AGENT, prefix=A2A_PREFIX))

        card = AgentCard.model_validate(response.json())
        assert card.protocol_version == "0.3.0"
        assert card.name == AGENT
        assert card.url == f"{A2A_BASE_URL}{A2A_PREFIX}/{AGENT}"
        assert card.capabilities.streaming is True

    async def test_does_not_publish_the_wiring_when_it_publishes_the_card(
        self, agent_app: AgentAppFactory
    ) -> None:
        """Instructions and capability wiring never appear in the card."""
        async with agent_app() as served:
            response = await served.client.get(card_path(AGENT, prefix=A2A_PREFIX))

        assert "answer" not in response.text
        assert "fake-model" not in response.text

    async def test_serves_the_card_without_credentials_when_authentication_is_enabled(
        self, agent_app: AgentAppFactory
    ) -> None:
        """The card path is the sole authentication exclusion (FR-041b)."""
        async with agent_app() as served:
            response = await served.client.get(card_path(AGENT, prefix=A2A_PREFIX))

        assert response.status_code == 200


class TestOptionality:
    """With no ``ai.a2a`` section nothing at all is published (T149, FR-041)."""

    async def test_mounts_no_routes_when_there_is_no_a2a_section(
        self, agent_host: AgentHostFactory
    ) -> None:
        """No section means no card route and no invocation route."""
        config = make_ai_config(endpoints={AGENT: ACTIVE_ENDPOINT})
        plans = [scripted_plan(AGENT)]
        host = agent_host(config=config, plans=plans)

        async with host:
            app = FastAPI()
            A2AExposure(host, config, plans, ResolvedAuth.unauthenticated()).mount_on(app)

        assert not AppSurface(app).paths_under(A2A_PREFIX)

    async def test_does_not_publish_an_agent_without_a_compiled_plan(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A name in ``expose`` with no compiled agent is not published."""
        a2a = A2AConfig(base_url=Dsn(A2A_BASE_URL), expose=(AGENT, "ghost"))
        async with agent_app(a2a=a2a) as served:
            paths = AppSurface(served.app).paths()

        assert f"{A2A_PREFIX}/ghost" not in paths
        assert f"{A2A_PREFIX}/{AGENT}" in paths


class TestStateSurfaceRefusal:
    """A stateful artifact and A2A exposure are refused together (T306, FR-014, AC-012)."""

    async def test_fails_to_start_when_a_stateful_artifact_is_exposed_over_a2a(
        self, agent_app: AgentAppFactory
    ) -> None:
        """Both halves of the conflict are named: the artifact and the surface."""
        plans = [scripted_plan(AGENT, state=OPEN_STATE_SHAPE)]
        with pytest.raises(AgentCompilationError) as raised:
            async with agent_app(plans=plans):
                pass  # pragma: no cover - binding fails before the body runs

        issue = raised.value.issues[0]
        assert issue.code is AgentErrorCode.STATE_SURFACE_UNSUPPORTED
        assert AGENT in issue.message
        assert "a2a" in issue.message

    async def test_starts_when_a_stateful_artifact_is_not_exposed_over_a2a(
        self, agent_app: AgentAppFactory
    ) -> None:
        """The same declared state boots when ``ai.a2a.expose`` does not name it."""
        plans = [scripted_plan(AGENT, state=OPEN_STATE_SHAPE)]
        a2a = A2AConfig(base_url=Dsn(A2A_BASE_URL), expose=("other",))
        async with agent_app(plans=plans, a2a=a2a) as served:
            paths = AppSurface(served.app).paths()

        assert f"{A2A_PREFIX}/{AGENT}" not in paths

    async def test_starts_when_a_stateless_artifact_is_exposed_over_a2a(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An artifact declaring no state is published over A2A normally."""
        plans = [scripted_plan(AGENT)]
        async with agent_app(plans=plans) as served:
            paths = AppSurface(served.app).paths()

        assert f"{A2A_PREFIX}/{AGENT}" in paths


_NO_TASK = {"code": -32001, "message": "Task not found", "data": {"reason": "no task is retained"}}
_NO_PUSH = {"code": -32003, "message": "Push notification not supported"}
_NO_EXTENDED_CARD = {
    "code": -32004,
    "message": "This operation is not supported",
    "data": {
        "method": "agent/getAuthenticatedExtendedCard",
        "reason": "the agent card does not advertise this operation",
    },
}


class TestMethods:
    """``message/send`` runs the agent; every other method answers the error of its cause."""

    @pytest.mark.parametrize(
        ("request_id", "message_fields"),
        [
            pytest.param(7, {}, id="loom-message"),
            pytest.param(0, {}, id="zero-id"),
            pytest.param(7, {"role": "agent"}, id="agent-role"),
            pytest.param(7, {"parts": [{"text": "hello"}]}, id="kindless-text"),
            pytest.param(7, {"taskId": ""}, id="empty-task"),
        ],
    )
    async def test_returns_a_terminal_task_when_it_sends_a_message(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        request_id: int,
        message_fields: Mapping[str, object],
    ) -> None:
        """A message the A2A 0.3 model admits completes the task in one run."""
        engine = ScriptedEngine()
        request = make(A2AMessage, method="message/send", request_id=request_id).body()
        request["params"]["message"].update(message_fields)
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=request, headers=caller_headers
            )

        body = response.json()
        assert body["id"] == request_id
        assert body["result"]["status"] == {"state": "completed"}
        assert body["result"]["artifacts"][0]["parts"][0]["data"] == DEFAULT_OUTPUT
        assert engine.stream_count == 1

    @pytest.mark.parametrize(
        ("method", "error"),
        [
            ("tasks/get", _NO_TASK),
            ("tasks/cancel", _NO_TASK),
            ("tasks/resubscribe", _NO_TASK),
            ("tasks/pushNotificationConfig/set", _NO_PUSH),
            ("tasks/pushNotificationConfig/get", _NO_PUSH),
            ("tasks/pushNotificationConfig/list", _NO_PUSH),
            ("tasks/pushNotificationConfig/delete", _NO_PUSH),
            ("agent/getAuthenticatedExtendedCard", _NO_EXTENDED_CARD),
        ],
        ids=str,
    )
    async def test_refuses_a_method_it_does_not_serve_with_the_error_of_its_cause(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        method: str,
        error: Mapping[str, object],
    ) -> None:
        """A method loom does not serve is HTTP 200 with the A2A 0.3 error of its cause."""
        request = make(A2AMessage, method=method).body() | {"params": {"id": "missing"}}
        async with agent_app() as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=request, headers=caller_headers
            )

        assert (response.status_code, response.json()["id"], response.json()["error"]) == (
            200,
            7,
            error,
        )


_TWIN_DATA = {"issuer": "Acme", "total": 42.5}


@pytest.mark.parametrize(
    ("plan", "output", "data"),
    [
        pytest.param(
            plan_with_output(AppraisalStruct),
            make(AppraisalStruct, **_TWIN_DATA),
            _TWIN_DATA,
            id="msgspec",
        ),
        pytest.param(
            plan_with_output(AppraisalModel),
            AppraisalModel(**_TWIN_DATA),
            _TWIN_DATA,
            id="pydantic",
        ),
        pytest.param(scripted_plan(AGENT), "hello", {"result": "hello"}, id="string"),
        pytest.param(scripted_plan(AGENT), [1, 2], {"result": [1, 2]}, id="array"),
    ],
)
class TestSdkClient:
    """The SDK client chooses its A2A 0.3 transport from the card."""

    async def _read_frames(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        plan: AgentPlan,
        output: object,
        *,
        streaming: bool,
    ) -> list[dict[str, Any]]:
        script = (
            *_TOOL_SCRIPT[:3],
            make(ToolCallEvent, tool=_SECRET_TOOL, call_id="call-2"),
            make(ToolResultEvent, call_id="call-2", ok=True),
            make(FinalEvent, output=output, usage=DEFAULT_USAGE),
        )
        async with agent_app(
            plans=(plan,), engines={AGENT: ScriptedEngine(script=script)}
        ) as served:
            served.client.headers.update(caller_headers)
            url = f"{A2A_BASE_URL}{A2A_PREFIX}/{AGENT}"
            card = await A2ACardResolver(served.client, url).get_agent_card()
            config = ClientConfig(streaming=streaming, httpx_client=served.client)
            request = SendMessageRequest(message=new_text_message("hello", role=Role.ROLE_USER))
            async with ClientFactory(config).create(card) as client:
                return [MessageToDict(frame) async for frame in client.send_message(request)]

    async def test_reads_the_terminal_task(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        plan: AgentPlan,
        output: object,
        data: object,
    ) -> None:
        frames = await self._read_frames(agent_app, caller_headers, plan, output, streaming=False)

        (terminal,) = frames
        assert terminal["task"]["artifacts"][0]["parts"][0]["data"] == data

    async def test_reads_the_stream_with_two_tool_calls(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        plan: AgentPlan,
        output: object,
        data: object,
    ) -> None:
        frames = await self._read_frames(agent_app, caller_headers, plan, output, streaming=True)

        task, _, first, _, second, _, output_frame, _ = frames
        task_id = task["task"]["id"]
        assert [
            first["statusUpdate"]["status"]["message"]["messageId"],
            second["statusUpdate"]["status"]["message"]["messageId"],
        ] == [f"{task_id}-step-1", f"{task_id}-step-2"]
        assert output_frame["artifactUpdate"]["artifact"]["parts"][0]["data"] == data


class TestStreaming:
    """``message/stream`` projects the same union the HTTP surface projects."""

    async def test_releases_the_run_slot_when_the_client_disconnects(
        self, agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> None:
        engine = ScriptedEngine(
            script=(
                make(TextDeltaEvent, text="Demand rose "),
                make(FinalEvent, output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE),
            ),
            delays_ms=(0, 60_000),
        )
        body = make(A2AMessage, method="message/stream").body()
        client = StreamingClient(msgspec.json.encode(body), leave=engine.started)
        scope = http_scope(
            method="POST",
            path=f"{A2A_PREFIX}/{AGENT}",
            query_string=b"",
            headers=[
                (b"content-type", b"application/json"),
                *(
                    (name.lower().encode(), value.encode())
                    for name, value in caller_headers.items()
                ),
            ],
        )
        async with agent_app(
            engines={AGENT: engine}, surfaces=(A2ASurface(), AgentsSurface()), max_concurrent_runs=1
        ) as served:
            async with asyncio.timeout(3):
                await client.call(served.app, scope)
                await engine.closing.wait()

            assert engine.cancel_count == 1

            engine.delays_ms = ()
            admitted = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}, headers=caller_headers
            )

        assert admitted.status_code == 200

    async def test_does_not_publish_the_capability_when_the_run_uses_a_tool(
        self, agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> None:
        """Neither the capability key, its arguments nor the summary reach the wire."""
        engines = {AGENT: ScriptedEngine(script=_TOOL_SCRIPT)}
        async with agent_app(engines=engines) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/stream").body(),
                headers=caller_headers,
            )

        assert _SECRET_TOOL not in response.text
        assert _SECRET_ARGUMENT not in response.text
        assert _SECRET_SUMMARY not in response.text
        assert "call-1" not in response.text

    async def test_publishes_only_the_opaque_ordinal_when_the_run_uses_a_tool(
        self, agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> None:
        """A tool call publishes ``step n/m`` and nothing else."""
        engines = {AGENT: ScriptedEngine(script=_TOOL_SCRIPT)}
        async with agent_app(engines=engines) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/stream").body(),
                headers=caller_headers,
            )

        working = SseBody(response.text).rpc_results()[2]
        assert working["status"]["message"]["parts"] == [{"kind": "text", "text": "step 1/8"}]

    async def test_projects_the_same_events_as_the_http_surface(
        self, agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> None:
        """T136: both surfaces are projections of one union (FR-039a).

        The same scripted run is served over ``/agents/{name}/stream`` and over
        ``message/stream``; the events correspond one for one, with the single
        documented difference that ``final`` projects to two A2A events. The
        leading A2A frame is the task envelope, which has no HTTP twin.
        """
        engines = {AGENT: ScriptedEngine(script=_TOOL_SCRIPT)}
        async with agent_app(engines=engines, surfaces=(A2ASurface(), AgentsSurface())) as served:
            http = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "hello"}, headers=caller_headers
            )
            a2a = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/stream").body(),
                headers=caller_headers,
            )

        results = SseBody(a2a.text).rpc_results()
        assert a2a.headers["x-accel-buffering"] == "no"
        assert results[-1]["final"] is True
        assert SseBody(http.text).names() == ["text_delta", "tool_call", "tool_result", "final"]
        assert [result["kind"] for result in results] == [
            "task",
            "artifact-update",
            "status-update",
            "status-update",
            "artifact-update",
            "status-update",
        ]


class TestUsageOnTheAgentSpan:
    """A2A publishes what a run spent, exactly as the HTTP surface does.

    Both surfaces close a ``Scope.AGENT`` span named ``agent_run``, so an
    operator querying the cost across agent spans must not get an answer that
    depends on which surface the caller happened to use.
    """

    @staticmethod
    async def _closing_meta(
        agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> Mapping[str, object]:
        recorder = EventCollector()
        async with agent_app(observability=Observability([recorder])) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/send").body(),
                headers=caller_headers,
            )
            assert response.status_code == 200
        return recorder.closing(Scope.AGENT).meta

    async def test_publishes_the_run_cost_when_it_sends_a_message(
        self, agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> None:
        """``message/send`` closes its span with the counters of the run."""
        meta = await self._closing_meta(agent_app, caller_headers)

        assert meta["gen_ai.usage.requests"] == DEFAULT_USAGE.requests
        assert meta["gen_ai.usage.tool_calls"] == DEFAULT_USAGE.tool_calls
        assert meta["gen_ai.usage.cost"] == pytest.approx(0.0021)
        assert meta["gen_ai.usage.cost_known"] is True


class TestFailureRedaction:
    """A failed run publishes its stable code and nothing else (T151 B1, B2)."""

    async def test_returns_the_stable_code_when_the_run_fails(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The caller still gets the code, plus a fixed catalogue detail."""
        engines = {AGENT: ScriptedEngine(script=_FAILING_SCRIPT)}
        async with agent_app(engines=engines) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/send").body(),
                headers=caller_headers,
            )

        assert _RUN_CANARY not in response.text
        assert "usecase_pricing" not in response.text
        error = response.json()["error"]
        assert error["code"] == -32603
        assert error["data"] == {
            "code": str(_FAILING_CODE),
            "detail": "a capability call exceeded its time limit",
        }
        assert CapturedLog(caplog).exception_types(AiEvent.RUN_FAILED) == [AgentRunError]

    async def test_does_not_return_the_exception_text_when_the_failure_is_unexpected(
        self, agent_app: AgentAppFactory, caller_headers: Mapping[str, str]
    ) -> None:
        """The catch-all answers a fixed message, like the HTTP surface does.

        An unanticipated exception carries file paths, DSNs and credential
        references in its text; none of it may reach an external caller.
        """
        engines = cast("Mapping[str, ScriptedEngine]", {AGENT: ExplodingEngine()})
        async with agent_app(engines=engines) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/send").body(),
                headers=caller_headers,
            )

        assert _CATCH_ALL_CANARY not in response.text
        assert response.json()["error"]["data"]["detail"] == "An unexpected error occurred"

    async def test_logs_a_stream_that_fails_with_its_exception(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        engines = cast("Mapping[str, ScriptedEngine]", {AGENT: ExplodingEngine()})
        async with agent_app(engines=engines) as served:
            await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/stream").body(),
                headers=caller_headers,
            )

        assert CapturedLog(caplog).exception_types(AiEvent.STREAM_FAILED) == [RuntimeError]


class TestConversations:
    """``contextId`` is the ``conversation_id``, on both methods (008 AC1-AC5, AC9)."""

    async def test_delivers_the_context_id_to_the_hook_when_the_client_sends_it(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """AC1: the sent ``contextId`` is echoed on the task and reaches the hook."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/send", context_id="c-42").body(),
                headers=caller_headers,
            )

        assert response.json()["result"]["contextId"] == "c-42"
        assert [cmd.conversation_id for cmd in conversation_recorder.commands] == ["c-42"]

    @pytest.mark.parametrize("context_id", [None, ""])
    async def test_mints_a_context_id_when_the_client_does_not_send_one(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
        context_id: str | None,
    ) -> None:
        """AC2: absent or empty, loom mints one and the hook gets the same id, never ``None``."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/send", context_id=context_id).body(),
                headers=caller_headers,
            )

        minted = response.json()["result"]["contextId"]
        assert re.fullmatch(r"[0-9a-f]{32}", minted)
        assert [cmd.conversation_id for cmd in conversation_recorder.commands] == [minted]

    async def test_stamps_the_context_id_on_every_frame_when_it_streams(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """AC3: every frame, the initial ``submitted`` task included, carries the sent id."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/stream", context_id="c-42").body(),
                headers=caller_headers,
            )

        results = SseBody(response.text).rpc_results()
        assert results[0]["kind"] == "task"
        assert results[0]["status"]["state"] == "submitted"
        assert [result["contextId"] for result in results] == ["c-42"] * len(results)
        assert [cmd.conversation_id for cmd in conversation_recorder.commands] == ["c-42"]

    async def test_delivers_the_context_id_to_the_loader_and_the_engine_over_a_conversational_plan(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """AC3: over a conversational plan, the loader and the engine see the sent id."""
        engine = ScriptedEngine()
        async with agent_app(
            deps=conversation_deps,
            plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK, conversation=LOAD_HISTORY),),
            engines={AGENT: engine},
        ) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}",
                json=A2AMessage("message/stream", context_id="c-42").body(),
                headers=caller_headers,
            )

        assert {result["contextId"] for result in SseBody(response.text).rpc_results()} == {"c-42"}
        assert [cmd.conversation_id for cmd in conversation_recorder.load_commands] == ["c-42"]
        assert engine.conversations == [Conversation(conversation_id="c-42")]

    @pytest.mark.parametrize("method", ["message/send", "message/stream"], ids=["send", "stream"])
    @pytest.mark.parametrize(
        ("message_fields", "code", "reason"),
        [
            pytest.param(
                {"contextId": "x" * 129}, -32602, "'params.message.contextId'", id="long-context"
            ),
            pytest.param(
                {"contextId": 7},
                -32602,
                f"'params.message.contextId' {_SCHEMA_MISMATCH}",
                id="non-string-context",
            ),
            pytest.param(
                {"taskId": 7},
                -32602,
                f"'params.message.taskId' {_SCHEMA_MISMATCH}",
                id="non-string-task",
            ),
            pytest.param({"parts": 3}, -32602, "'params.message.parts'", id="scalar-parts"),
            pytest.param(
                {"parts": [{"kind": "text", "text": None}, _TEXT]},
                -32602,
                "'params.message.parts.0'",
                id="null-text",
            ),
            pytest.param({"role": None}, -32602, "'params.message.role'", id="no-role"),
            pytest.param({"role": _CANARY}, -32602, "'params.message.role'", id="unknown-role"),
            pytest.param(
                {"messageId": None}, -32602, "'params.message.messageId'", id="no-message-id"
            ),
            pytest.param(
                {"metadata": 5}, -32602, "'params.message.metadata'", id="scalar-metadata"
            ),
            pytest.param(
                {"taskId": "t-1", "contextId": 9},
                -32602,
                "'params.message.contextId'",
                id="malformed-context",
            ),
            pytest.param(
                {"taskId": "t-1", "parts": [5]},
                -32602,
                "'params.message.parts.0'",
                id="non-object-part",
            ),
            pytest.param({"taskId": "t-1"}, -32001, "'params.message.taskId'", id="missing-task"),
            pytest.param(
                {"taskId": "t-1", "parts": []},
                -32001,
                "'params.message.taskId'",
                id="task-before-parts",
            ),
            pytest.param(
                {"taskId": "t-1", "contextId": "x" * 129},
                -32001,
                "'params.message.taskId'",
                id="task-before-thread",
            ),
            pytest.param(
                {"contextId": "x" * 129, "parts": [_DATA]},
                -32602,
                "'params.message.contextId'",
                id="thread-before-kind",
            ),
            pytest.param({"parts": [_DATA]}, -32005, "'params.message.parts'", id="data-part"),
            pytest.param(
                {"parts": [_TEXT, _FILE]}, -32005, "'params.message.parts'", id="text-and-file"
            ),
            pytest.param(
                {"parts": [{"kind": "text", "text": "x" * 2048}, _DATA]},
                -32005,
                "'params.message.parts'",
                id="kind-before-size",
            ),
            pytest.param({"parts": []}, -32602, "text part", id="empty-parts"),
            pytest.param(
                {"parts": [{"kind": "text", "text": "x" * 2048}]},
                -32602,
                "1024 bytes",
                id="long-prompt",
            ),
            pytest.param(
                {"parts": [{"kind": "text", "text": "é" * 513}]},
                -32602,
                "1024 bytes",
                id="long-prompt-in-bytes",
            ),
        ],
    )
    async def test_refuses_a_message_before_starting_a_run(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
        caplog: pytest.LogCaptureFixture,
        method: str,
        message_fields: Mapping[str, object],
        code: int,
        reason: str,
    ) -> None:
        body = make(A2AMessage, method=method).body()
        message = body["params"]["message"] | message_fields
        body["params"]["message"] = {
            key: value for key, value in message.items() if value is not None
        }
        await self._assert_refusal(
            agent_app,
            caller_headers,
            conversation_deps,
            conversation_recorder,
            caplog,
            body,
            code,
            reason,
        )

    @pytest.mark.parametrize("method", ["message/send", "message/stream"], ids=["send", "stream"])
    @pytest.mark.parametrize(
        ("params", "path"),
        [
            pytest.param([], "'params'", id="params-not-an-object"),
            pytest.param(
                make(A2AMessage, method="message/send").body()["params"]
                | {"configuration": {"blocking": "maybe"}},
                "'params.configuration.blocking'",
                id="malformed-configuration",
            ),
        ],
    )
    async def test_refuses_a_malformed_params_object(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
        caplog: pytest.LogCaptureFixture,
        method: str,
        params: list[object] | dict[str, object],
        path: str,
    ) -> None:
        body = make(A2AMessage, method=method).body()
        body["params"] = params
        await self._assert_refusal(
            agent_app,
            caller_headers,
            conversation_deps,
            conversation_recorder,
            caplog,
            body,
            -32602,
            path,
        )

    async def _assert_refusal(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
        caplog: pytest.LogCaptureFixture,
        body: dict[str, Any],
        code: int,
        reason: str,
    ) -> None:
        engine = ScriptedEngine()
        observer = EventCollector()
        async with agent_app(
            deps=conversation_deps,
            plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),),
            engines={AGENT: engine},
            observability=Observability([observer]),
            max_prompt_bytes=1024,
        ) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=body, headers=caller_headers
            )

        error = response.json()["error"]
        assert (response.headers["content-type"], response.json()["id"]) == ("application/json", 7)
        assert error["code"] == code
        assert reason in error["data"]["reason"]
        assert "x" * 129 not in response.text
        assert _CANARY not in response.text
        assert conversation_recorder.commands == []
        assert engine.stream_count == 0
        assert observer.scoped(Scope.AGENT) == []
        assert CapturedLog(caplog).named(AiEvent.ENDPOINT_FAILED) == []


class TestAnonymousOptOut:
    """Anonymity is granted by an active stanza only (T151 I1, I2)."""

    async def test_invokes_without_credentials_when_the_active_stanza_allows_it(
        self, anonymous_app: AgentAppFactory
    ) -> None:
        """An active stanza with ``allow_anonymous`` serves an unauthenticated caller."""
        endpoints = {AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=True)}
        async with anonymous_app(endpoints=endpoints) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=A2AMessage("message/send").body()
            )

        assert response.json()["result"]["status"]["state"] == "completed"

    async def test_fails_to_start_when_a_disabled_stanza_declares_anonymous(
        self, anonymous_app: AgentAppFactory
    ) -> None:
        """A disabled HTTP stanza grants nothing, so its opt-out is not inherited.

        Otherwise switching the HTTP surface off while leaving
        ``allow_anonymous: true`` behind would keep anonymous invocation alive
        on the one surface published to the internet.
        """
        endpoints = {
            AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, enabled=False, allow_anonymous=True)
        }
        with pytest.raises(ConfigError):
            async with anonymous_app(endpoints=endpoints):
                pass  # pragma: no cover - binding fails before the body runs

    async def test_fails_to_start_when_publishing_without_a_usable_authenticator(
        self, anonymous_app: AgentAppFactory
    ) -> None:
        """Publishing with no authenticator and no opt-out is a dead route, not a posture."""
        endpoints = {AGENT: ACTIVE_ENDPOINT}
        with pytest.raises(ConfigError) as raised:
            async with anonymous_app(endpoints=endpoints):
                pass  # pragma: no cover - binding fails before the body runs

        assert AGENT in str(raised.value)


class TestPublicationAnnouncement:
    """Start-up says exactly which agents are reachable from outside."""

    @pytest.mark.parametrize(
        ("anonymous", "enabled", "conversational", "admitted_anonymously"),
        [
            (False, True, False, False),
            (False, True, True, False),
            (True, True, False, True),
            (True, True, True, True),
            (True, False, False, False),
        ],
        ids=["authenticated", "authenticated-conv", "anonymous", "anonymous-conv", "disabled"],
    )
    async def test_the_one_event_names_the_route_and_how_callers_are_admitted(
        self,
        agent_app: AgentAppFactory,
        deps: StubDepsFactory,
        caplog: pytest.LogCaptureFixture,
        request: pytest.FixtureRequest,
        anonymous: bool,
        enabled: bool,
        conversational: bool,
        admitted_anonymously: bool,
    ) -> None:
        """A disabled stanza is not anonymous; a conversation makes the id the credential."""
        endpoints = {
            AGENT: msgspec.structs.replace(
                ACTIVE_ENDPOINT, enabled=enabled, allow_anonymous=anonymous
            )
        }
        plans = (
            (scripted_plan(AGENT, on_output=RECORD_TURN_HOOK, conversation=LOAD_HISTORY),)
            if conversational
            else (scripted_plan(AGENT),)
        )
        serving_deps = request.getfixturevalue("conversation_deps" if conversational else "deps")
        with caplog.at_level(logging.WARNING):
            async with agent_app(deps=serving_deps, endpoints=endpoints, plans=plans):
                pass

        assert CapturedLog(caplog).named(AiEvent.A2A_AGENT_PUBLISHED) == [
            {
                AiKey.AGENT: AGENT,
                LogField.HTTP_ROUTE: f"{A2A_PREFIX}/{AGENT}",
                AiKey.ANONYMOUS: admitted_anonymously,
                AiKey.CONVERSATIONAL: conversational,
            }
        ]


class TestBodyLimit:
    """The prompt cap applies to the JSON-RPC route too (FR-033a)."""

    @pytest.mark.parametrize(
        ("wrapper", "options", "expected"),
        [
            (
                RaisingReceive,
                {"error": TransportError(400, "REFUSED", "refused by the transport")},
                (-32602, 0),
            ),
            (RaisingReceive, {"error": BodyTooLarge(7)}, (-32603, 1)),
            (AnotherRequestsRefusal, {}, (-32603, 1)),
        ],
        ids=[
            "transport-error",
            "body-too-large-from-the-transport",
            "another-requests-refusal",
        ],
    )
    async def test_a_failure_while_the_body_is_read_answers_by_its_kind(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        caplog: pytest.LogCaptureFixture,
        wrapper: Callable[..., ASGIApp],
        options: dict[str, Any],
        expected: tuple[int, int],
    ) -> None:
        """A ``TransportError`` is ``-32602``; a refusal the agent's limit did not make fails."""
        async with agent_app() as served:
            served.app.add_middleware(wrapper, **options)
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", content=b"{}", headers=caller_headers
            )

        failures = CapturedLog(caplog).named(AiEvent.ENDPOINT_FAILED)
        assert (response.json()["error"]["code"], len(failures)) == expected


_CALLER_HEADERS = {SUBJECT_HEADER: "a2a-caller"}
_JWT = jwt_test_auth()
_CALLER = make(
    Identity,
    subject="a2a-caller",
    attributes={"email": "a2a-caller@example.com"},
    mechanism="test-header",
)


class TestResponseProtocol:
    """Where the protocol boundary sits: authentication outside, the rest inside.

    ``require_caller`` runs before JSON-RPC exists for this request, so an
    unverified caller is refused at the transport (HTTP 401, flat body).
    Everything after it — body read, envelope decode, method dispatch, the run
    itself — is inside the protocol and answers HTTP 200 with a JSON-RPC error
    object, whatever the failure.
    """

    async def test_responds_the_standard_401_when_the_verified_caller_is_missing(
        self, agent_app: AgentAppFactory
    ) -> None:
        """Authentication precedes the protocol, so it answers outside it.

        ``require_caller`` asks the lock every private route asks: the answer
        is an HTTP status with the mechanism's challenge, outside the JSON-RPC envelope.
        """
        async with agent_app() as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=A2AMessage("message/send").body()
            )

        assert (response.status_code, response.headers["www-authenticate"]) == (
            401,
            HeaderAuthenticator.www_authenticate,
        )
        assert "jsonrpc" not in response.text

    async def test_an_open_agent_refuses_an_expired_token(self, agent_app: AgentAppFactory) -> None:
        """A client that sent a credential learns it failed, as RFC 6750 asks."""
        engine = RecordingScriptedEngine()
        endpoints = {AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=True)}
        authenticator = JwtAuthenticator(_JWT.config)
        middleware = (Middleware(AuthenticationMiddleware, authenticator=authenticator),)
        expired = {"authorization": f"Bearer {_JWT.token('a2a-caller', ttl_seconds=-3600)}"}
        async with agent_app(
            endpoints=endpoints, middleware=middleware, engines={AGENT: engine}
        ) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=A2AMessage("message/send").body(), headers=expired
            )

        assert (response.status_code, response.headers["www-authenticate"], engine.identities) == (
            401,
            INVALID_TOKEN_CHALLENGE,
            [],
        )

    @pytest.mark.parametrize(
        ("allow_anonymous", "headers", "identities"),
        [
            pytest.param(False, _CALLER_HEADERS, [_CALLER], id="private"),
            pytest.param(True, _CALLER_HEADERS, [_CALLER], id="anonymous-allowed-verified-caller"),
            pytest.param(True, {}, [ANONYMOUS], id="anonymous-allowed-no-credentials"),
        ],
    )
    async def test_the_run_is_handed_the_caller_require_caller_resolved(
        self,
        allow_anonymous: bool,
        headers: Mapping[str, str],
        identities: list[Identity],
        agent_app: AgentAppFactory,
    ) -> None:
        """The agent runs as the verified caller, ``ANONYMOUS`` only when no one presented one."""
        engine = RecordingScriptedEngine()
        endpoints = {
            AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=allow_anonymous)
        }
        async with agent_app(endpoints=endpoints, engines={AGENT: engine}) as served:
            await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", json=A2AMessage("message/send").body(), headers=headers
            )

        assert engine.identities == identities

    @pytest.mark.parametrize(
        ("body", "expected_code", "expected_id", "reason"),
        [
            pytest.param(b"not json at all", -32700, None, "", id="non-json-body"),
            pytest.param(b'{"method":3, !!!', -32700, None, "", id="type-then-syntax"),
            pytest.param(b"[] trailing", -32700, None, "", id="array-then-syntax"),
            pytest.param(
                _RPC + b'"method":"message/send","params":"\xff"}', -32700, None, "", id="not-utf-8"
            ),
            pytest.param(
                _RPC + b'"method":"tasks/get","extra":1e400}', -32001, 7, "", id="unread-number"
            ),
            pytest.param(
                _RPC + b'"method":1e400}', -32600, 7, _BAD_ENVELOPE, id="method-out-of-range"
            ),
            pytest.param(
                b'{"jsonrpc":2.0,"id":7,"method":"message/send"}',
                -32600,
                7,
                _BAD_ENVELOPE,
                id="numeric-version",
            ),
            pytest.param(
                b'{"jsonrpc":"1.0","id":7,"method":"message/send"}',
                -32600,
                7,
                _BAD_ENVELOPE,
                id="wrong-version",
            ),
            pytest.param(b'{"jsonrpc":"2.0","id":3}', -32600, 3, _BAD_ENVELOPE, id="no-method"),
            pytest.param(
                b'{"jsonrpc":"2.0","method":"message/send"}',
                -32600,
                None,
                _BAD_ENVELOPE,
                id="no-id",
            ),
            pytest.param(
                b'{"jsonrpc":"2.0","id":null,"method":"message/send"}',
                -32600,
                None,
                _BAD_ENVELOPE,
                id="null-id",
            ),
            pytest.param(
                _RPC + b'"method":"message/unknown","params":[]}',
                -32601,
                7,
                "",
                id="unknown-method",
            ),
            pytest.param(
                _RPC + b'"method":"tasks/list","params":{}}', -32601, 7, "", id="not-a-0.3-method"
            ),
            pytest.param(
                _RPC + b'"method":"tasks/get","params":5}', -32001, 7, "", id="params-not-read"
            ),
            pytest.param(_RPC + b'"method":"message/send"}', -32602, 7, "", id="params-omitted"),
            pytest.param(
                _RPC + b'"method":"message/send","padding":"' + b"x" * 200_000,
                -32602,
                None,
                "",
                id="oversized-body",
            ),
        ],
    )
    async def test_responds_json_rpc_when_the_failure_happens_after_require_caller(
        self,
        agent_app: AgentAppFactory,
        caller_headers: Mapping[str, str],
        caplog: pytest.LogCaptureFixture,
        body: bytes,
        expected_code: int,
        expected_id: int | None,
        reason: str,
    ) -> None:
        """Malformed input answers with the first applicable JSON-RPC refusal."""
        async with agent_app(max_prompt_bytes=1024) as served:
            response = await served.client.post(
                f"{A2A_PREFIX}/{AGENT}", content=body, headers=caller_headers
            )

        payload = response.json()
        assert (
            response.status_code,
            payload["jsonrpc"],
            payload["error"]["code"],
            payload["id"],
        ) == (200, "2.0", expected_code, expected_id)
        assert reason in payload["error"].get("data", {}).get("reason", "")
        assert "code" not in payload
        assert CapturedLog(caplog).named(AiEvent.ENDPOINT_FAILED) == []
