"""HTTP surface of the agent host (T086-T095, T098).

Drives :class:`AgentExposure` over a live :class:`AgentHost` backed by
scripted engines, asserting the wire contract in
``specs/001-ai-agent-layer/contracts/http-sse.md``: double opt-in mounting,
401 before 404, the body cap enforced while reading, the run-error status
table, the SSE surface, the redacted health projection, and the import
containment that keeps ``loom.ai`` out of an application with no ``ai:``
section.
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import httpx
import msgspec
import pytest
from fastapi import FastAPI
from starlette.middleware import Middleware
from starlette.types import ASGIApp

from loom.ai.abc import (
    AgentEvent,
    ErrorEvent,
    FinalEvent,
    HealthState,
    TextDeltaEvent,
)
from loom.ai.config import A2AConfig
from loom.ai.errors import (
    CONVERSATION_LOAD_FAILED_MESSAGE,
    CONVERSATION_LOAD_TIMEOUT_MESSAGE,
    HOOK_FAILED_MESSAGE,
    AgentRunErrorCode,
)
from loom.ai.event import AiEvent, AiKey
from loom.core.config.errors import ConfigError
from loom.core.errors import Forbidden
from loom.core.identity import ANONYMOUS, Identity
from loom.core.log_names import LogField
from loom.core.model import loom_type
from loom.core.model.redaction import Dsn
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.http.asgi import BodyTooLarge
from loom.http.auth.abc import Authenticator
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.agents.endpoints import AgentExposure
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
    AgentConfigFactory,
    AgentHostFactory,
    AgentsSurface,
)
from tests.helpers.agents import (
    ACTIVE_ENDPOINT,
    AGENT,
    DEFAULT_MCP_SERVER,
    LOAD_HISTORY,
    OPEN_STATE_SHAPE,
    OUTPUT_TWINS,
    RECORD_TURN_HOOK,
    SCHEMA_STATE_SHAPE,
    UNHURRIED_POLICIES,
    ConversationRecorder,
    RecordingDepsFactory,
    RecordingScriptedEngine,
    make_mcp_capability,
    plan_with_output,
    scripted_plan,
)
from tests.helpers.ai import (
    DEFAULT_OUTPUT,
    DEFAULT_USAGE,
    ScriptedEngine,
    StubDepsFactory,
)
from tests.helpers.asgi import (
    AnotherRequestsRefusal,
    RaisingReceive,
    StalledClient,
    StreamingClient,
)
from tests.helpers.authenticators import SUBJECT_HEADER, FailingAuthenticator, HeaderAuthenticator
from tests.helpers.composition import ProjectFactory
from tests.helpers.lifecycle import EventCollector
from tests.helpers.loggers import CapturedLog
from tests.helpers.openapi import AppSurface
from tests.helpers.source_tree import SRC
from tests.helpers.sse import SseBody

_INTERACTION_ID_LENGTH = 32
"""Length of the ``uuid4().hex`` the host mints per admitted run."""
_NEW_MESSAGES = b'[{"kind": "request", "conversation_id": "c-42"}]'
_SCRIPT_WITH_MESSAGES = (
    TextDeltaEvent(text="ok"),
    FinalEvent(output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE, messages=_NEW_MESSAGES),
)
"""A success script whose ``final`` carries the run's new messages."""
_PROMPT = b'{"prompt": "p"}'
_RESULT_KEYS = {"output", "usage", "interaction_id", "hook_result"}
"""The only keys a completed run publishes, on ``/run`` and on the ``final`` frame."""


class TestMounting:
    """Double opt-in: only ``enabled`` agents with a named ``auth`` mount (T095)."""

    async def test_mounts_no_route_when_the_agent_is_not_in_endpoints(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An agent absent from ``ai.endpoints`` exposes no route at all."""
        async with agent_app(plans=(scripted_plan(AGENT), scripted_plan("hidden"))) as served:
            assert f"{AGENTS_PREFIX}/hidden/run" not in AppSurface(served.app).paths()

    async def test_responds_404_when_the_agent_is_not_in_endpoints(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A compiled but unexposed agent is unreachable for a verified caller."""
        async with agent_app(plans=(scripted_plan(AGENT), scripted_plan("hidden"))) as served:
            response = await served.client.post(f"{AGENTS_PREFIX}/hidden/run", json={"prompt": "p"})

            assert response.status_code == 404

    async def test_responds_a_null_interaction_id_when_it_fails_before_admission(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A refusal before any run exists still carries the key, as ``null``."""
        async with agent_app(plans=(scripted_plan(AGENT), scripted_plan("hidden"))) as served:
            response = await served.client.post(f"{AGENTS_PREFIX}/hidden/run", json={"prompt": "p"})

            assert response.json() == {
                "code": "AGENT_NOT_FOUND",
                "message": "no agent named 'hidden' is exposed",
                "interaction_id": None,
            }

    async def test_mounts_no_route_when_the_agent_is_disabled(
        self, agent_app: AgentAppFactory
    ) -> None:
        """``enabled: false`` is an opt-out even with a named authentication."""
        async with agent_app(
            endpoints={AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, enabled=False)}
        ) as served:
            assert f"{AGENTS_PREFIX}/{AGENT}/run" not in AppSurface(served.app).paths()

    async def test_fails_to_start_when_no_usable_authenticator_exists(
        self, agent_host: AgentHostFactory, agent_config: AgentConfigFactory
    ) -> None:
        """Opting in without an authenticator and without anonymous aborts start-up."""
        config = agent_config(endpoints={AGENT: ACTIVE_ENDPOINT})
        host = agent_host(config=config)

        app = FastAPI()

        async with host:
            with pytest.raises(ConfigError):
                AgentExposure(
                    host, config, ResolvedAuth.unauthenticated(), prefix=AGENTS_PREFIX
                ).mount_on(app)

    @pytest.mark.parametrize(
        ("allow_anonymous", "conversational"),
        [(False, False), (False, True), (True, False), (True, True)],
        ids=["authenticated", "authenticated-conv", "anonymous", "anonymous-conv"],
    )
    async def test_the_one_event_of_the_mount_tells_how_callers_are_admitted(
        self,
        agent_app: AgentAppFactory,
        deps: StubDepsFactory,
        caplog: pytest.LogCaptureFixture,
        request: pytest.FixtureRequest,
        allow_anonymous: bool,
        conversational: bool,
    ) -> None:
        """Anonymity removes the identity and a conversation makes the id the credential."""
        plans = (
            (scripted_plan(AGENT, on_output=RECORD_TURN_HOOK, conversation=LOAD_HISTORY),)
            if conversational
            else (scripted_plan(AGENT),)
        )
        serving_deps = request.getfixturevalue("conversation_deps" if conversational else "deps")
        endpoints = {
            AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=allow_anonymous)
        }
        with caplog.at_level(logging.WARNING):
            async with agent_app(deps=serving_deps, endpoints=endpoints, plans=plans):
                pass

        assert CapturedLog(caplog).named(AiEvent.ENDPOINT_MOUNTED) == [
            {
                AiKey.AGENT: AGENT,
                LogField.HTTP_ROUTE: f"{AGENTS_PREFIX}/{AGENT}",
                AiKey.ANONYMOUS: allow_anonymous,
                AiKey.CONVERSATIONAL: conversational,
            }
        ]


class TestAuthenticationBeforeExistence:
    """401 precedes 404 so the surface cannot enumerate agents (T089)."""

    async def test_responds_401_when_the_agent_does_not_exist_and_the_caller_is_anonymous(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An anonymous probe for an unknown agent gets 401, never 404 (FR-029b)."""
        async with agent_app(middleware=()) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/does-not-exist/run", json={"prompt": "p"}
            )

            assert response.status_code == 401

    async def test_responds_401_when_the_agent_exists_and_the_caller_is_anonymous(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An anonymous caller is refused before the agent is even resolved."""
        async with agent_app(middleware=()) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            assert response.status_code == 401


_ADA_HEADERS = {SUBJECT_HEADER: "ada"}
_REFUSED_HEADERS = {SUBJECT_HEADER: " "}
_JWT = jwt_test_auth()
_EXPIRED_TOKEN = {"authorization": f"Bearer {_JWT.token('ada', ttl_seconds=-3600)}"}
_INVALID_TOKEN = 'Bearer error="invalid_token"'
_KEYS_DOWN = FailingAuthenticator(AuthenticationUnavailable("keys down"))
_ADA = make(
    Identity, subject="ada", attributes={"email": "ada@example.com"}, mechanism="test-header"
)


class TestAgentLock:
    """Run, stream and health ask the route's lock, unless the endpoint allows anonymous."""

    @pytest.mark.parametrize(
        ("allow_anonymous", "headers", "answer"),
        [
            pytest.param(False, _REFUSED_HEADERS, (401, _INVALID_TOKEN, 1, []), id="private"),
            pytest.param(False, _ADA_HEADERS, (200, None, 1, [_ADA]), id="private-verified-caller"),
            pytest.param(True, {}, (200, None, 1, [ANONYMOUS]), id="anonymous-allowed"),
            pytest.param(
                True,
                _REFUSED_HEADERS,
                (401, _INVALID_TOKEN, 1, []),
                id="anonymous-allowed-refused-credential",
            ),
            pytest.param(
                True,
                _ADA_HEADERS,
                (200, None, 1, [_ADA]),
                id="anonymous-allowed-verified-caller",
            ),
        ],
    )
    async def test_allow_anonymous_decides_whether_a_run_must_verify(
        self,
        allow_anonymous: bool,
        headers: dict[str, str],
        answer: tuple[int, str | None, int, list[Identity]],
        agent_app: AgentAppFactory,
    ) -> None:
        """Both ask the mechanism once; only a private agent refuses a request with nothing."""
        authenticator = HeaderAuthenticator()
        engine = RecordingScriptedEngine()
        endpoints = {
            AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=allow_anonymous)
        }
        middleware = (Middleware(AuthenticationMiddleware, authenticator=authenticator),)
        async with agent_app(
            endpoints=endpoints, middleware=middleware, engines={AGENT: engine}
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}, headers=headers
            )

        assert (
            response.status_code,
            response.headers.get("www-authenticate"),
            len(authenticator.seen),
            engine.identities,
        ) == answer

    @pytest.mark.parametrize(
        ("route", "allow_anonymous", "authenticator", "headers", "answer"),
        [
            pytest.param(
                "run",
                True,
                JwtAuthenticator(_JWT.config),
                _EXPIRED_TOKEN,
                (401, _INVALID_TOKEN, []),
                id="run-expired-jwt",
            ),
            pytest.param(
                "stream",
                True,
                JwtAuthenticator(_JWT.config),
                _EXPIRED_TOKEN,
                (401, _INVALID_TOKEN, []),
                id="stream-expired-jwt",
            ),
            pytest.param(
                "stream",
                True,
                HeaderAuthenticator(),
                _ADA_HEADERS,
                (200, None, [_ADA]),
                id="stream-header",
            ),
            pytest.param(
                "run",
                True,
                _KEYS_DOWN,
                _ADA_HEADERS,
                (503, None, []),
                id="run-open-outage",
            ),
            pytest.param(
                "stream",
                True,
                _KEYS_DOWN,
                _ADA_HEADERS,
                (503, None, []),
                id="stream-open-outage",
            ),
            pytest.param(
                "run",
                False,
                _KEYS_DOWN,
                _ADA_HEADERS,
                (503, None, []),
                id="run-private-outage",
            ),
        ],
    )
    async def test_the_agent_answers_what_the_mechanism_decides(
        self,
        route: str,
        allow_anonymous: bool,
        authenticator: Authenticator,
        headers: dict[str, str],
        answer: tuple[int, str | None, list[Identity]],
        agent_app: AgentAppFactory,
    ) -> None:
        """An expired token is refused, and a credential outside ``Authorization`` verifies."""
        engine = RecordingScriptedEngine()
        endpoints = {
            AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=allow_anonymous)
        }
        middleware = (Middleware(AuthenticationMiddleware, authenticator=authenticator),)
        async with agent_app(
            endpoints=endpoints, middleware=middleware, engines={AGENT: engine}
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/{route}", json={"prompt": "p"}, headers=headers
            )

        assert (
            response.status_code,
            response.headers.get("www-authenticate"),
            engine.identities,
        ) == answer


class TestRun:
    """``POST /run`` returns the decoded output and its usage (T087)."""

    async def test_returns_output_and_usage_when_the_identity_is_valid(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A verified caller gets a 200 carrying the decoded output and usage, encoded once."""
        async with agent_app() as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            assert response.status_code == 200
            body = response.json()
            assert len(body.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert body == {
                "output": dict(DEFAULT_OUTPUT),
                "usage": {
                    "input_tokens": DEFAULT_USAGE.input_tokens,
                    "output_tokens": DEFAULT_USAGE.output_tokens,
                    "requests": DEFAULT_USAGE.requests,
                    "duration_ms": DEFAULT_USAGE.duration_ms,
                    "cache_read_tokens": DEFAULT_USAGE.cache_read_tokens,
                    "cache_write_tokens": DEFAULT_USAGE.cache_write_tokens,
                    "tool_calls": DEFAULT_USAGE.tool_calls,
                    "cost": str(DEFAULT_USAGE.cost),
                    "details": dict(DEFAULT_USAGE.details),
                },
                "hook_result": None,
            }

    async def test_responds_422_when_the_body_carries_an_unknown_key(
        self, agent_app: AgentAppFactory
    ) -> None:
        """The body accepts nothing beyond the documented keys."""
        async with agent_app() as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "history": []}
            )

            assert response.status_code == 422
            assert response.json()["code"] == "INVALID_REQUEST"


class TestConversationId:
    """``conversation_id`` is an opaque body field copied into the hook's command (AC12)."""

    async def test_delivers_the_conversation_id_to_the_command_when_it_is_given(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """The value on the body reaches the command untouched."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert response.status_code == 200
            assert [command.conversation_id for command in conversation_recorder.commands] == [
                "c-42"
            ]

    async def test_delivers_none_when_no_conversation_id_is_given(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """A body without the field delivers ``None``."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            await served.client.post(f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"})

            assert [command.conversation_id for command in conversation_recorder.commands] == [None]

    @pytest.mark.parametrize("value", ["x" * 129, ""])
    async def test_responds_422_when_the_conversation_id_is_out_of_bounds(
        self, agent_app: AgentAppFactory, value: str
    ) -> None:
        """Out-of-bound values are refused at decode, before any run is admitted."""
        async with agent_app() as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "conversation_id": value}
            )

            assert response.status_code == 422
            assert response.json()["code"] == "INVALID_REQUEST"
            assert response.json()["interaction_id"] is None


class TestHookOverHttp:
    """The output hook seen from the wire: ids, results and failures (AC13)."""

    async def test_returns_the_interaction_id_and_the_hook_result_when_the_hook_completes(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """The ``/run`` body carries the id the hook saw and what the hook returned."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            body = response.json()
            assert len(body["interaction_id"]) == _INTERACTION_ID_LENGTH
            assert body["hook_result"] == {"triage_id": body["interaction_id"]}
            assert [command.interaction_id for command in conversation_recorder.commands] == [
                body["interaction_id"]
            ]

    async def test_emits_final_with_the_hooks_result_when_it_streams(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """The ``final`` frame carries the id and the hook's result, and the hook ran first."""
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            chunks: list[bytes] = []

            def _on_body(chunk: bytes) -> None:
                chunks.append(chunk)
                if b"event: final" in chunk:
                    conversation_recorder.timeline.append("final")

            client = StreamingClient(_PROMPT, leave=asyncio.Event(), on_frame=_on_body)
            status = await client.post(served.app, f"{AGENTS_PREFIX}/{AGENT}/stream")

            assert status == 200
            assert conversation_recorder.timeline == ["hook", "final"]
            final = SseBody(b"".join(chunks).decode("utf-8")).frame("final")
            assert len(final["interaction_id"]) == _INTERACTION_ID_LENGTH
            assert final["hook_result"] == {"triage_id": final["interaction_id"]}

    async def test_responds_500_hook_failed_with_the_interaction_id_when_the_hook_raises(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """The body is the fixed text plus the id; the exception detail stays server-side."""
        conversation_recorder.failure = ValueError("secret detail")
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            assert response.status_code == 500
            body = response.json()
            assert len(body.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert body == {"code": "HOOK_FAILED", "message": "An unexpected error occurred"}
            assert "secret detail" not in response.text

    async def test_emits_an_error_with_the_interaction_id_when_the_hook_raises_in_stream(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """On ``/stream`` the same failure is one ``error`` frame carrying the id."""
        conversation_recorder.failure = ValueError("secret detail")
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert SseBody(response.text).names() == ["text_delta", "error"]
            error = SseBody(response.text).frame("error")
            assert len(error.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert error == {"code": "HOOK_FAILED", "message": HOOK_FAILED_MESSAGE}
            assert "secret detail" not in response.text

    @pytest.mark.parametrize(
        ("path", "body", "stall_on_frame"),
        [
            (f"{AGENTS_PREFIX}/{AGENT}/stream", _PROMPT, None),
            (f"{AGENTS_PREFIX}/{AGENT}/stream", _PROMPT, 1),
            (
                f"{A2A_PREFIX}/{AGENT}",
                msgspec.json.encode(make(A2AMessage, method="message/stream").body()),
                2,
            ),
        ],
        ids=["disconnect", "agent-stalled-send", "a2a-stalled-send"],
    )
    async def test_commits_once_and_releases_the_slot_on_transport_loss(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
        caplog: pytest.LogCaptureFixture,
        path: str,
        body: bytes,
        stall_on_frame: int | None,
    ) -> None:
        """Losing the transport while the hook runs preserves its commit and frees admission."""
        conversation_recorder.gate = asyncio.Event()
        if stall_on_frame is None:
            client = StreamingClient(body, leave=conversation_recorder.entered)
            transport_lost = client.gone
        else:
            stalled = StalledClient(body, stall_on_frame=stall_on_frame)
            client = stalled
            transport_lost = stalled.stalled

        async with agent_app(
            deps=conversation_deps,
            plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK, policies=UNHURRIED_POLICIES),),
            max_concurrent_runs=1,
            surfaces=(make(AgentsSurface), make(A2ASurface)),
            a2a=make(A2AConfig, base_url=Dsn(A2A_BASE_URL), expose=(AGENT,)),
        ) as served:
            with caplog.at_level(logging.WARNING):
                async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
                    request = tasks.create_task(client.post(served.app, path))
                    try:
                        await transport_lost.wait()
                        await conversation_recorder.entered.wait()
                        refused = await served.client.post(
                            f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
                        )
                    finally:
                        conversation_recorder.gate.set()
                assert request.result() == 200
                admitted = await served.client.post(
                    f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
                )

        if stall_on_frame is None:
            assert SseBody(client.body).names() == ["text_delta"]
        assert refused.status_code == 429
        assert refused.json()["code"] == AgentRunErrorCode.TOO_MANY_RUNS
        assert admitted.status_code == 200
        assert conversation_deps.uow.log == ["begin", "commit", "begin", "commit"]
        assert "aclose" not in caplog.text
        assert not any(
            record.levelno >= logging.ERROR
            or getattr(record, LogField.HTTP_RESPONSE_STATUS_CODE, None) == 500
            for record in caplog.records
        )

    async def test_responds_403_when_the_hooks_rules_refuse(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """A ``Forbidden`` raised by the hook keeps its meaning on the wire."""
        conversation_recorder.failure = Forbidden("triage of INC-1 is restricted")
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            assert response.status_code == 403
            body = response.json()
            assert body["code"] == "UNAUTHORIZED"
            assert len(body["interaction_id"]) == _INTERACTION_ID_LENGTH


class TestNoHistoryOverTheWire:
    """A run's new messages never reach the wire (006 AC13)."""

    async def test_responds_with_only_the_four_keys_when_the_final_carries_messages(
        self, agent_app: AgentAppFactory
    ) -> None:
        """``/run`` projects the result explicitly: ``messages`` cannot leak as base64."""
        engine = ScriptedEngine(script=_SCRIPT_WITH_MESSAGES)
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert response.status_code == 200
            assert set(response.json()) == _RESULT_KEYS

    async def test_emits_final_with_the_four_keys_when_the_final_carries_messages(
        self, agent_app: AgentAppFactory
    ) -> None:
        """The ``final`` frame keeps its published shape whatever the event carries."""
        engine = ScriptedEngine(script=_SCRIPT_WITH_MESSAGES)
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert SseBody(response.text).names() == ["text_delta", "final"]
            assert set(SseBody(response.text).frame("final")) == _RESULT_KEYS


class TestLoaderOverHttp:
    """The conversation loader seen from the wire: failures and the caller (006 AC13)."""

    async def test_responds_500_with_the_fixed_text_when_the_loader_fails(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """A failed load is a coded 500 with the fixed text and the run's id, nothing else."""
        conversation_recorder.load_failure = ValueError("secret detail")
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, conversation=LOAD_HISTORY),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert response.status_code == 500
            body = response.json()
            assert len(body.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert body == {
                "code": "CONVERSATION_LOAD_FAILED",
                "message": "An unexpected error occurred",
            }

    async def test_emits_a_single_error_when_the_loader_fails_in_stream(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """On ``/stream`` the same failure is the single frame, with the same fields."""
        conversation_recorder.load_failure = ValueError("secret detail")
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, conversation=LOAD_HISTORY),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert SseBody(response.text).names() == ["error"]
            frame = SseBody(response.text).frame("error")
            assert len(frame.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert frame == {
                "code": "CONVERSATION_LOAD_FAILED",
                "message": CONVERSATION_LOAD_FAILED_MESSAGE,
            }

    async def test_emits_a_single_error_when_the_loader_times_out_in_stream(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """A loader timeout is the single ``error`` frame with its own code and no ``final``."""
        conversation_recorder.load_failure = TimeoutError()
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, conversation=LOAD_HISTORY),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert SseBody(response.text).names() == ["error"]
            frame = SseBody(response.text).frame("error")
            assert len(frame.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert frame == {
                "code": "CONVERSATION_LOAD_TIMEOUT",
                "message": CONVERSATION_LOAD_TIMEOUT_MESSAGE,
            }

    async def test_responds_403_when_the_loaders_rules_refuse(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """A ``Forbidden`` raised by the loader keeps its meaning on the wire."""
        conversation_recorder.load_failure = Forbidden("thread c-42 belongs to another subject")
        async with agent_app(
            deps=conversation_deps, plans=(scripted_plan(AGENT, conversation=LOAD_HISTORY),)
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert response.status_code == 403
            body = response.json()
            assert body["code"] == "UNAUTHORIZED"
            assert len(body["interaction_id"]) == _INTERACTION_ID_LENGTH

    async def test_loads_as_anonymous_when_the_endpoint_allows_anonymous(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """An anonymous mount runs the loader as the anonymous identity, by value."""
        async with agent_app(
            deps=conversation_deps,
            plans=(scripted_plan(AGENT, conversation=LOAD_HISTORY),),
            endpoints={AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=True)},
            middleware=(),
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p", "conversation_id": "c-42"}
            )

            assert response.status_code == 200
            assert conversation_recorder.load_callers == [ANONYMOUS]


class TestBodyCap:
    """The prompt cap is enforced while reading, never from the header (T088)."""

    async def test_responds_413_prompt_too_large_when_the_body_exceeds_the_cap(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An oversized body is refused with 413 and the stable ``PROMPT_TOO_LARGE`` code."""
        async with agent_app(max_prompt_bytes=32) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "x" * 200_000}
            )

        assert (response.status_code, response.json()["code"]) == (413, "PROMPT_TOO_LARGE")

    @pytest.mark.parametrize(
        ("wrapper", "options"),
        [(RaisingReceive, {"error": BodyTooLarge(7)}), (AnotherRequestsRefusal, {})],
        ids=["raised-by-the-transport", "another-requests-refusal"],
    )
    @pytest.mark.parametrize(
        ("route", "expected"), [("run", (500, 1)), ("stream", (500, 0))], ids=["run", "stream"]
    )
    async def test_a_body_refusal_its_own_limit_did_not_make_is_an_unexpected_failure(
        self,
        agent_app: AgentAppFactory,
        caplog: pytest.LogCaptureFixture,
        route: str,
        expected: tuple[int, int],
        wrapper: Callable[..., ASGIApp],
        options: dict[str, Any],
    ) -> None:
        """A ``BodyTooLarge`` the agent's own limit did not make is no ``413``."""
        async with agent_app() as served:
            served.app.add_middleware(wrapper, **options)
            transport = httpx.ASGITransport(app=served.app, raise_app_exceptions=False)
            async with httpx.AsyncClient(transport=transport, base_url="http://agents.test") as raw:
                response = await raw.post(f"{AGENTS_PREFIX}/{AGENT}/{route}", content=b"{}")

        failures = CapturedLog(caplog).named(AiEvent.ENDPOINT_FAILED)
        assert (response.status_code, len(failures)) == expected


class TestState:
    """``state``'s single decode, its own cap and the normalised mapping (T304)."""

    async def test_omitted_defaults_reach_the_engine_normalised_and_never_echo_back(
        self, agent_app: AgentAppFactory
    ) -> None:
        engine = RecordingScriptedEngine()
        async with agent_app(
            plans=[scripted_plan(AGENT, state=SCHEMA_STATE_SHAPE)], engines={AGENT: engine}
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run",
                json={"prompt": "assess", "state": {"brand": "civic"}},
            )

        assert response.status_code == 200
        assert "state" not in response.json()
        assert engine.states == [{"brand": "civic", "km": 0}]

    async def test_state_against_no_declared_shape_is_422_naming_the_field(
        self, agent_app: AgentAppFactory
    ) -> None:
        """AC-009: a stateless artefact refuses a non-empty ``state``, naming itself."""
        async with agent_app(plans=[scripted_plan(AGENT)]) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run",
                json={"prompt": "assess", "state": {"brand": "civic"}},
            )

        body = response.json()
        assert response.status_code == 422
        assert body["code"] == "STATE_NOT_DECLARED"
        assert AGENT in body["message"]

    async def test_a_state_missing_a_required_field_is_422(
        self, agent_app: AgentAppFactory
    ) -> None:
        """AC-008: a malformed state never reaches the engine — no run, no usage."""
        engine = RecordingScriptedEngine()
        async with agent_app(
            plans=[scripted_plan(AGENT, state=SCHEMA_STATE_SHAPE)], engines={AGENT: engine}
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "assess", "state": {}}
            )

        assert response.status_code == 422
        assert engine.states == []
        assert engine.stream_count == 0
        assert response.json()["code"] == "INVALID_STATE"

    async def test_a_large_state_is_413_naming_state_with_a_legal_prompt(
        self, agent_app: AgentAppFactory
    ) -> None:
        """AC-013: ``state``'s own cap, distinct from the prompt's.

        The state stays under the *total* body cap (``max_prompt_bytes`` +
        ``max_state_bytes`` + ``BODY_OVERHEAD_BYTES``), so the generic body-size
        guard never fires first: only ``state``'s own cap does.
        """
        async with agent_app(
            plans=[scripted_plan(AGENT, state=OPEN_STATE_SHAPE)], max_state_bytes=32
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run",
                json={"prompt": "assess", "state": {"brand": "x" * 5_000}},
            )

        assert response.status_code == 413
        assert response.json()["code"] == "STATE_TOO_LARGE"

    async def test_a_large_prompt_still_gives_its_own_413_with_a_legal_state(
        self, agent_app: AgentAppFactory
    ) -> None:
        """AC-013: ``max_prompt_bytes`` keeps measuring the prompt alone (FR-015)."""
        async with agent_app(
            plans=[scripted_plan(AGENT, state=OPEN_STATE_SHAPE)], max_prompt_bytes=32
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run",
                json={"prompt": "x" * 200_000, "state": {"brand": "civic"}},
            )

        assert response.status_code == 413
        assert response.json()["code"] == "PROMPT_TOO_LARGE"

    async def test_stream_resolves_state_the_same_way_as_run(
        self, agent_app: AgentAppFactory
    ) -> None:
        engine = RecordingScriptedEngine()
        async with agent_app(
            plans=[scripted_plan(AGENT, state=SCHEMA_STATE_SHAPE)], engines={AGENT: engine}
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream",
                json={"prompt": "assess", "state": {"brand": "civic"}},
            )

        assert response.status_code == 200
        assert "state" not in SseBody(response.text).frame("final")
        assert engine.states == [{"brand": "civic", "km": 0}]


class TestErrorMapping:
    """Run-error codes map to the published status codes (contract table)."""

    @pytest.mark.parametrize(
        ("code", "status"),
        [
            (AgentRunErrorCode.OUTPUT_SCHEMA_VIOLATION, 422),
            (AgentRunErrorCode.MAX_ITERATIONS_EXCEEDED, 422),
            (AgentRunErrorCode.USAGE_LIMIT_EXCEEDED, 422),
            (AgentRunErrorCode.PROVIDER_UNAVAILABLE, 503),
            (AgentRunErrorCode.TOOL_UNAVAILABLE, 503),
            (AgentRunErrorCode.TOOL_TIMEOUT, 504),
            (AgentRunErrorCode.RUN_TIMEOUT, 504),
            (AgentRunErrorCode.TOO_MANY_RUNS, 429),
            (AgentRunErrorCode.UNAUTHORIZED, 403),
            (AgentRunErrorCode.HOOK_FAILED, 500),
            (AgentRunErrorCode.CONVERSATION_LOAD_FAILED, 500),
            (AgentRunErrorCode.CONVERSATION_LOAD_TIMEOUT, 504),
            (AgentRunErrorCode.COST_NOT_MEASURABLE, 500),
        ],
        ids=str,
    )
    async def test_maps_the_status_when_the_run_fails(
        self,
        agent_app: AgentAppFactory,
        code: AgentRunErrorCode,
        status: int,
    ) -> None:
        """Each run-error code produces its documented HTTP status."""
        engine = ScriptedEngine(script=(ErrorEvent(code=code, message="scripted"),))
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            assert response.status_code == status

    @pytest.mark.parametrize(
        ("code", "status", "message"),
        [
            (AgentRunErrorCode.PROVIDER_UNAVAILABLE, 503, "The service is temporarily unavailable"),
            (AgentRunErrorCode.RUN_TIMEOUT, 504, "An unexpected error occurred"),
            (AgentRunErrorCode.TOOL_CALL_FAILED, 500, "An unexpected error occurred"),
        ],
    )
    async def test_a_5xx_answers_the_fixed_message_and_logs_the_original(
        self,
        agent_app: AgentAppFactory,
        caplog: pytest.LogCaptureFixture,
        code: AgentRunErrorCode,
        status: int,
        message: str,
    ) -> None:
        leaky = "APIConnectionError: https://llm.internal/v1 api_key=sk-live-123"
        engine = ScriptedEngine(script=(ErrorEvent(code=code, message=leaky),))
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

        body = response.json()
        assert len(body.pop("interaction_id")) == _INTERACTION_ID_LENGTH
        assert (response.status_code, body) == (status, {"code": str(code), "message": message})
        [record] = [r for r in caplog.records if r.levelname == "ERROR"]
        assert record.exc_info
        assert str(record.exc_info[1]) == leaky


class TestStream:
    """``POST /stream`` is SSE, with pre-stream failures as status codes (T090)."""

    @staticmethod
    def _script() -> tuple[AgentEvent, ...]:
        return (
            TextDeltaEvent(text="Demand rose "),
            FinalEvent(output={"answer": "42"}, usage=DEFAULT_USAGE),
        )

    async def test_emits_the_frames_in_order_when_the_identity_is_valid(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An unbuffered SSE response whose frames arrive in script order, terminal event last."""
        engine = ScriptedEngine(script=self._script())
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert (
                response.headers["content-type"].split(";")[0],
                response.headers["x-accel-buffering"],
                response.headers["cache-control"],
                SseBody(response.text).names(),
            ) == ("text/event-stream", "no", "no-store", ["text_delta", "final"])

    async def test_responds_401_when_it_fails_before_the_first_byte(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A pre-stream failure is a status code, never an SSE frame."""
        async with agent_app(middleware=()) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert response.status_code == 401

    async def test_emits_an_in_band_error_when_it_fails_after_the_first_byte(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A failure after the first byte travels in-band as an ``error`` frame."""
        engine = ScriptedEngine(
            script=(
                TextDeltaEvent(text="Demand rose "),
                ErrorEvent(code=AgentRunErrorCode.PROVIDER_RATE_LIMITED, message="rate limited"),
            )
        )
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert SseBody(response.text).names() == ["text_delta", "error"]


@pytest.mark.parametrize(("library", "cls", "answer"), OUTPUT_TWINS)
class TestOutputProjection:
    """``/run`` and the SSE ``final`` frame carry the answer as builtins (SC-001)."""

    async def test_run_body_carries_the_hook_payload(
        self,
        agent_app: AgentAppFactory,
        library: str,
        cls: type[Any],
        answer: object,
    ) -> None:
        """The ``/run`` body's ``output`` is a JSON object equal to the hook payload."""
        del library
        plan = plan_with_output(cls, name=AGENT)
        engine = ScriptedEngine(script=(FinalEvent(output=answer, usage=DEFAULT_USAGE),))
        async with agent_app(plans=(plan,), engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

            assert response.json()["output"] == loom_type(cls).to_builtins(answer)

    async def test_sse_final_carries_the_hook_payload(
        self,
        agent_app: AgentAppFactory,
        library: str,
        cls: type[Any],
        answer: object,
    ) -> None:
        """The SSE ``final`` frame's ``output`` is a JSON object equal to the hook payload."""
        del library
        plan = plan_with_output(cls, name=AGENT)
        engine = ScriptedEngine(script=(FinalEvent(output=answer, usage=DEFAULT_USAGE),))
        async with agent_app(plans=(plan,), engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert SseBody(response.text).frame("final")["output"] == loom_type(cls).to_builtins(
                answer
            )


class TestStreamTracing:
    """``POST /stream`` is attributed: exactly one agent span, never one per delta."""

    @staticmethod
    def _script() -> tuple[AgentEvent, ...]:
        return (
            TextDeltaEvent(text="Demand "),
            TextDeltaEvent(text="rose "),
            TextDeltaEvent(text="12%"),
            FinalEvent(output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE),
        )

    @staticmethod
    async def _stream_with_recorder(
        *,
        agent_app: AgentAppFactory,
    ) -> EventCollector:
        """Drive one full ``/stream`` request and return the events it emitted."""
        recorder = EventCollector()
        engine = ScriptedEngine(script=TestStreamTracing._script())
        async with agent_app(
            engines={AGENT: engine}, observability=Observability([recorder])
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )
            assert SseBody(response.text).names() == [
                "text_delta",
                "text_delta",
                "text_delta",
                "final",
            ]
        return recorder

    async def test_emits_a_single_agent_span_when_serving_a_stream(
        self, agent_app: AgentAppFactory
    ) -> None:
        """One run is one span: three deltas do not become three spans."""
        events = await self._stream_with_recorder(agent_app=agent_app)

        assert len(events.of(Scope.AGENT, EventKind.START)) == 1

    async def test_closes_the_span_when_the_stream_ends(self, agent_app: AgentAppFactory) -> None:
        """The span closes when the generator is exhausted, not when the handler returns."""
        events = await self._stream_with_recorder(agent_app=agent_app)

        assert len(events.of(Scope.AGENT, EventKind.END)) == 1

    async def test_settles_the_run_when_the_client_abandons_the_stream(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A disconnect cancels the run, closes its span, and frees its slot."""
        recorder = EventCollector()
        engine = ScriptedEngine(
            script=(
                make(TextDeltaEvent, text="Demand rose "),
                make(FinalEvent, output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE),
            ),
            delays_ms=(0, 60_000),
        )
        async with agent_app(
            engines={AGENT: engine},
            observability=Observability([recorder]),
            max_concurrent_runs=1,
        ) as served:
            client = StreamingClient.leaving_after_first_frame(_PROMPT)
            async with asyncio.timeout(3):
                await client.post(served.app, f"{AGENTS_PREFIX}/{AGENT}/stream")
                await engine.closing.wait()

            agent_kinds = recorder.kinds(Scope.AGENT)
            assert engine.started.is_set()
            assert engine.cancel_count == 1
            assert agent_kinds[0] is EventKind.START
            assert agent_kinds[-1] in (EventKind.END, EventKind.ERROR)

            engine.delays_ms = ()
            admitted = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )

        assert admitted.status_code == 200

    async def test_attributes_the_agent_and_the_mechanism_when_serving_a_stream(
        self, agent_app: AgentAppFactory, identity: Identity
    ) -> None:
        """The span carries what ran and over which route, never who ran it."""
        events = await self._stream_with_recorder(agent_app=agent_app)

        start = events.of(Scope.AGENT, EventKind.START)[0]
        assert "subject" not in start.meta
        assert start.meta["agent"] == AGENT
        assert start.meta["mechanism"] == identity.mechanism
        assert start.meta["route"] == f"{AGENTS_PREFIX}/{{name}}/stream"
        assert start.meta["method"] == "POST"


class TestUsageOnTheAgentSpan:
    """The closing attributes of the agent span carry what the run spent.

    The response has carried the usage from the start; the span had none, so
    an operator comparing two models on cost or on model round trips had to
    correlate provider-side invocation logs by time window.
    """

    @staticmethod
    async def _agent_events(
        suffix: str,
        *,
        agent_app: AgentAppFactory,
        engine: ScriptedEngine | None = None,
    ) -> EventCollector:
        """Drive one successful request and return the events it emitted."""
        recorder = EventCollector()
        async with agent_app(
            engines={AGENT: engine if engine is not None else ScriptedEngine()},
            observability=Observability([recorder]),
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/{suffix}", json={"prompt": "p"}
            )
            assert response.status_code == 200
        return recorder

    @staticmethod
    def _closing_usage(events: EventCollector) -> Mapping[str, object]:
        """Return the usage attributes of the single closing event."""
        end = events.of(Scope.AGENT, EventKind.END)[0]
        return {key: value for key, value in end.meta.items() if key.startswith("gen_ai.usage.")}

    async def test_publishes_every_counter_when_a_run_completes(
        self, agent_app: AgentAppFactory
    ) -> None:
        """Cost and model round trips are readable off the span, not off provider logs."""
        events = await self._agent_events("run", agent_app=agent_app)

        assert self._closing_usage(events) == {
            "gen_ai.usage.input_tokens": DEFAULT_USAGE.input_tokens,
            "gen_ai.usage.output_tokens": DEFAULT_USAGE.output_tokens,
            "gen_ai.usage.cache_read.input_tokens": DEFAULT_USAGE.cache_read_tokens,
            "gen_ai.usage.cache_creation.input_tokens": DEFAULT_USAGE.cache_write_tokens,
            "gen_ai.usage.requests": DEFAULT_USAGE.requests,
            "gen_ai.usage.tool_calls": DEFAULT_USAGE.tool_calls,
            "gen_ai.usage.cost": pytest.approx(0.0021),
            "gen_ai.usage.cost_known": True,
            "gen_ai.usage.details.reasoning_tokens": 5,
        }

    async def test_keeps_the_usage_off_the_opening_attributes(
        self, agent_app: AgentAppFactory
    ) -> None:
        """Nothing is spent yet when the span opens, so nothing is claimed there."""
        events = await self._agent_events("run", agent_app=agent_app)

        start = events.of(Scope.AGENT, EventKind.START)[0]
        usage_keys = [key for key in start.meta if key.startswith("gen_ai.usage.")]

        assert usage_keys == []

    async def test_publishes_no_cost_when_the_model_has_no_price(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An absent cost publishes no attribute: a zero would read as a free run."""
        engine = ScriptedEngine(
            script=(
                FinalEvent(
                    output=DEFAULT_OUTPUT, usage=msgspec.structs.replace(DEFAULT_USAGE, cost=None)
                ),
            )
        )
        events = await self._agent_events("run", agent_app=agent_app, engine=engine)

        usage = self._closing_usage(events)
        assert "gen_ai.usage.cost" not in usage
        assert usage["gen_ai.usage.cost_known"] is False

    async def test_publishes_what_a_failed_run_burned(self, agent_app: AgentAppFactory) -> None:
        """A run that spends and then fails reports the spend: it was not free."""
        recorder = EventCollector()
        engine = ScriptedEngine(
            script=(
                ErrorEvent(
                    code=AgentRunErrorCode.OUTPUT_SCHEMA_VIOLATION,
                    message="the model answered outside the declared schema",
                    usage=DEFAULT_USAGE,
                ),
            )
        )
        async with agent_app(
            engines={AGENT: engine}, observability=Observability([recorder])
        ) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
            )
            assert response.status_code == 422

        closing = recorder.closing(Scope.AGENT)
        assert closing.meta["gen_ai.usage.requests"] == DEFAULT_USAGE.requests
        assert closing.meta["gen_ai.usage.cost"] == pytest.approx(0.0021)

    async def test_publishes_the_same_counters_when_it_streams(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A streamed run is attributed like a complete one: same run, same span."""
        completed = await self._agent_events("run", agent_app=agent_app)
        streamed = await self._agent_events("stream", agent_app=agent_app)

        assert self._closing_usage(streamed) == self._closing_usage(completed)


class TestHealth:
    """``GET /health`` is cached, redacted for anonymous callers (T093/T094)."""

    async def test_an_open_agent_answers_an_anonymous_caller_the_aggregate_only(
        self, agent_app: AgentAppFactory
    ) -> None:
        """No ``checks``, so no dependency identifier, reaches an anonymous caller (FR-029c)."""
        plan = scripted_plan(AGENT, capabilities=(make_mcp_capability(DEFAULT_MCP_SERVER),))
        endpoints = {AGENT: msgspec.structs.replace(ACTIVE_ENDPOINT, allow_anonymous=True)}
        async with agent_app(plans=(plan,), endpoints=endpoints, middleware=()) as served:
            await served.host.probe_health()
            response = await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")

        assert (response.status_code, response.json()) == (200, {"status": "ok"})

    async def test_returns_checks_when_the_caller_is_authenticated(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A verified caller gets the per-dependency breakdown."""
        plan = scripted_plan(AGENT, capabilities=(make_mcp_capability(DEFAULT_MCP_SERVER),))
        async with agent_app(plans=(plan,)) as served:
            await served.host.probe_health()
            response = await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")

            assert "checks" in response.json()

    async def test_responds_503_when_the_agent_is_unavailable(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An ``unavailable`` aggregate is reported with a 503 status."""
        engine = ScriptedEngine(health_status=HealthState.UNAVAILABLE)
        async with agent_app(engines={AGENT: engine}) as served:
            await served.host.probe_health()
            response = await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")

            assert response.status_code == 503

    async def test_reports_probing_when_the_first_probe_has_not_finished(
        self, agent_app: AgentAppFactory
    ) -> None:
        """Before the first probe completes the status is ``degraded``/``probing``."""
        engine = ScriptedEngine(health_gate=asyncio.Event())
        async with agent_app(engines={AGENT: engine}, health_cache_ttl_ms=5000) as served:
            body = (await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")).json()

            assert (body["status"], body["detail"]) == ("degraded", "probing")

    async def test_does_not_block_when_the_first_probe_has_not_finished(
        self, agent_app: AgentAppFactory
    ) -> None:
        """The scrape never waits on the probe: it answers from the cache."""
        engine = ScriptedEngine(health_gate=asyncio.Event())
        loop = asyncio.get_running_loop()
        async with agent_app(engines={AGENT: engine}, health_cache_ttl_ms=5000) as served:
            started = loop.time()
            await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")
            elapsed = loop.time() - started

            assert elapsed < 0.050, f"the health scrape blocked for {elapsed:.3f}s"


_CONTAINMENT_SCRIPT = """
import sys

from loom.http.fastapi.app import create_app, describe_fastapi_app

app = create_app(sys.argv[1])
description = describe_fastapi_app(app)
if "agents" in description:
    raise SystemExit("an app with no ai: section described an 'agents' section")
leaked = sorted(name for name in sys.modules if name == "loom.ai" or name.startswith("loom.ai."))
if leaked:
    raise SystemExit("loom.ai leaked into an app with no ai: section: " + ", ".join(leaked))
"""


class TestAiContainment:
    """An application without an ``ai:`` section never imports the agent pillar."""

    def test_does_not_import_loom_ai_when_the_config_has_no_ai_section(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Neither building nor describing it imports ``loom.ai`` (T098, SC-013).

        Covers both routes into the pillar — ``create_app`` and the
        post-construction ``describe_fastapi_app`` — and runs in a clean
        interpreter so modules imported by unrelated suites inside the pytest
        process cannot mask the leak.
        """
        config_path = Path(fixture_project())
        project = config_path.parent
        env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(SRC.parent), str(project)])}

        result = subprocess.run(
            [sys.executable, "-c", _CONTAINMENT_SCRIPT, str(config_path)],
            capture_output=True,
            text=True,
            check=False,
            env=env,
            cwd=str(project),
        )

        assert result.returncode == 0, result.stderr
