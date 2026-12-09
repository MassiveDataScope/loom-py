"""HTTP surface of the agent host (T086-T095, T098).

Drives ``mount_agent_endpoints`` over a live :class:`AgentHost` backed by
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
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
import msgspec
import pytest
import yaml
from fastapi import FastAPI

from loom.ai.abc import (
    AgentEvent,
    ErrorEvent,
    FinalEvent,
    StateShape,
    TextDeltaEvent,
)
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
from loom.core.model import loom_type, msgspec_type
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.http.asgi import BodyTooLarge
from loom.http.fastapi.agents.endpoints import mount_agent_endpoints
from tests.helpers.agent_apps import (
    AGENT,
    AGENTS_PREFIX,
    MCP_SERVER,
    AgentAppFactory,
    AgentConfigFactory,
    AgentHostFactory,
)
from tests.helpers.agents import (
    OUTPUT_TWINS,
    ConversationRecorder,
    RecordingDepsFactory,
    RecordingScriptedEngine,
    conversational_plan,
    make_endpoint,
    make_mcp_capability,
    make_plan,
    plan_with_output,
)
from tests.helpers.ai import (
    DEFAULT_OUTPUT,
    DEFAULT_USAGE,
    ScriptedEngine,
    StubDepsFactory,
)
from tests.helpers.asgi import AnotherRequestsRefusal, RaisingReceive
from tests.helpers.lifecycle import EventCollector
from tests.helpers.loggers import CapturedLog
from tests.helpers.openapi import AppSurface
from tests.helpers.source_tree import SRC
from tests.helpers.sse import SseBody

_INTERACTION_ID_LENGTH = 32
"""Length of the ``uuid4().hex`` the host mints per admitted run."""
_NEW_MESSAGES = b'[{"kind": "request", "conversation_id": "c-42"}]'
_RESULT_KEYS = {"output", "usage", "interaction_id", "hook_result"}
"""The only keys a completed run publishes, on ``/run`` and on the ``final`` frame."""


async def _asgi_post(
    app: FastAPI,
    path: str,
    chunks: Sequence[bytes],
    headers: Sequence[tuple[bytes, bytes]],
    *,
    on_body: Callable[[bytes], None] | None = None,
) -> int:
    """POST raw body chunks over ASGI and return the response status.

    Args:
        app: Application under test.
        path: Request path.
        chunks: Body chunks, sent one ASGI message each.
        headers: Raw request headers.
        on_body: Called with every non-empty response body chunk the moment it
            reaches the wire, so a test can order it against other work.
    """
    messages: list[dict[str, Any]] = [
        {"type": "http.request", "body": chunk, "more_body": True} for chunk in chunks
    ]
    messages.append({"type": "http.request", "body": b"", "more_body": False})
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        if messages:
            return messages.pop(0)
        # A streaming response listens for the disconnect concurrently with
        # the body: a receive that never suspends would starve the frames.
        await asyncio.Event().wait()
        return {"type": "http.disconnect"}

    async def send(message: Any) -> None:
        sent.append(dict(message))
        if on_body is not None and message["type"] == "http.response.body" and message.get("body"):
            on_body(message["body"])

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": list(headers),
        "client": ("testclient", 50000),
        "server": ("agents.test", 80),
    }
    await app(scope, receive, send)
    return int(next(m["status"] for m in sent if m["type"] == "http.response.start"))


def _script_with_messages() -> tuple[AgentEvent, ...]:
    """A success script whose ``final`` carries the run's new messages."""
    return (
        TextDeltaEvent(text="ok"),
        FinalEvent(output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE, messages=_NEW_MESSAGES),
    )


async def _abandon_stream_when(app: FastAPI, path: str, signal: asyncio.Event) -> None:
    """Drive one ``/stream`` request over ASGI and disconnect once *signal* is set.

    ``httpx.ASGITransport`` buffers the whole response, so it cannot express a
    client that walks away; the raw ASGI call can.
    """
    pending: list[dict[str, Any]] = [
        {"type": "http.request", "body": b'{"prompt": "p"}', "more_body": False}
    ]

    async def receive() -> dict[str, Any]:
        if pending:
            return pending.pop(0)
        await signal.wait()
        return {"type": "http.disconnect"}

    async def send(message: Any) -> None:
        del message

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", b"application/json")],
        "client": ("testclient", 50000),
        "server": ("agents.test", 80),
    }
    await app(scope, receive, send)


class TestMounting:
    """Double opt-in: only ``enabled`` agents with a named ``auth`` mount (T095)."""

    async def test_mounts_no_route_when_the_agent_is_not_in_endpoints(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An agent absent from ``ai.endpoints`` exposes no route at all."""
        async with agent_app(plans=(make_plan(AGENT), make_plan("hidden"))) as served:
            assert f"{AGENTS_PREFIX}/hidden/run" not in AppSurface(served.app).paths()

    async def test_responds_404_when_the_agent_is_not_in_endpoints(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A compiled but unexposed agent is unreachable for a verified caller."""
        async with agent_app(plans=(make_plan(AGENT), make_plan("hidden"))) as served:
            response = await served.client.post(f"{AGENTS_PREFIX}/hidden/run", json={"prompt": "p"})

            assert response.status_code == 404

    async def test_responds_a_null_interaction_id_when_it_fails_before_admission(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A refusal before any run exists still carries the key, as ``null``."""
        async with agent_app(plans=(make_plan(AGENT), make_plan("hidden"))) as served:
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
        async with agent_app(endpoints={AGENT: make_endpoint(enabled=False)}) as served:
            assert f"{AGENTS_PREFIX}/{AGENT}/run" not in AppSurface(served.app).paths()

    async def test_fails_to_start_when_no_usable_authenticator_exists(
        self, agent_host: AgentHostFactory, agent_config: AgentConfigFactory
    ) -> None:
        """Opting in without an authenticator and without anonymous aborts start-up."""
        config = agent_config(endpoints={AGENT: make_endpoint(allow_anonymous=False)})
        host = agent_host(config=config)

        app = FastAPI()

        async with host:
            with pytest.raises(ConfigError):
                mount_agent_endpoints(
                    app, host=host, config=config, authenticator=None, prefix=AGENTS_PREFIX
                )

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
            (conversational_plan(AGENT, loader=True),) if conversational else (make_plan(AGENT),)
        )
        serving_deps = request.getfixturevalue("conversation_deps" if conversational else "deps")
        endpoints = {AGENT: make_endpoint(allow_anonymous=allow_anonymous)}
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
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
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
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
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
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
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
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
            chunks: list[bytes] = []

            def _on_body(chunk: bytes) -> None:
                chunks.append(chunk)
                if b"event: final" in chunk:
                    conversation_recorder.timeline.append("final")

            status = await _asgi_post(
                served.app,
                f"{AGENTS_PREFIX}/{AGENT}/stream",
                [b'{"prompt": "p"}'],
                [(b"content-type", b"application/json")],
                on_body=_on_body,
            )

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
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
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
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert SseBody(response.text).names() == ["text_delta", "error"]
            error = SseBody(response.text).frame("error")
            assert len(error.pop("interaction_id")) == _INTERACTION_ID_LENGTH
            assert error == {"code": "HOOK_FAILED", "message": HOOK_FAILED_MESSAGE}
            assert "secret detail" not in response.text

    async def test_commits_once_and_releases_the_slot_when_the_client_abandons_during_the_hook(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A disconnect mid-hook neither cuts the record nor closes a running generator."""
        conversation_recorder.gate = asyncio.Event()
        async with agent_app(
            deps=conversation_deps, plans=(conversational_plan(AGENT),), max_concurrent_runs=1
        ) as served:
            with caplog.at_level(logging.WARNING):
                request = asyncio.ensure_future(
                    _abandon_stream_when(
                        served.app, f"{AGENTS_PREFIX}/{AGENT}/stream", conversation_recorder.entered
                    )
                )
                await conversation_recorder.entered.wait()
                await asyncio.sleep(0.05)  # the disconnect reaches the stream

                refused = await served.client.post(
                    f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
                )

                conversation_recorder.gate.set()
                await request
                admitted = await served.client.post(
                    f"{AGENTS_PREFIX}/{AGENT}/run", json={"prompt": "p"}
                )

        assert refused.status_code == 429
        assert refused.json()["code"] == AgentRunErrorCode.TOO_MANY_RUNS
        assert admitted.status_code == 200
        assert conversation_deps.uow.log == ["begin", "commit", "begin", "commit"]
        assert "aclose" not in caplog.text

    async def test_responds_403_when_the_hooks_rules_refuse(
        self,
        agent_app: AgentAppFactory,
        conversation_deps: RecordingDepsFactory,
        conversation_recorder: ConversationRecorder,
    ) -> None:
        """A ``Forbidden`` raised by the hook keeps its meaning on the wire."""
        conversation_recorder.failure = Forbidden("triage of INC-1 is restricted")
        async with agent_app(deps=conversation_deps, plans=(conversational_plan(AGENT),)) as served:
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
        engine = ScriptedEngine(script=_script_with_messages())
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
        engine = ScriptedEngine(script=_script_with_messages())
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
            deps=conversation_deps, plans=(conversational_plan(AGENT, hook=False, loader=True),)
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
            deps=conversation_deps, plans=(conversational_plan(AGENT, hook=False, loader=True),)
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
            deps=conversation_deps, plans=(conversational_plan(AGENT, hook=False, loader=True),)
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
            deps=conversation_deps, plans=(conversational_plan(AGENT, hook=False, loader=True),)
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
            plans=(conversational_plan(AGENT, hook=False, loader=True),),
            endpoints={AGENT: make_endpoint(allow_anonymous=True)},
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
        wrapper: type,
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


class _StateWithDefault(msgspec.Struct, forbid_unknown_fields=True):
    """A state shape with one required field and one declared default."""

    brand: str
    km: int = 0


_SCHEMA_STATE = StateShape(schema={"type": "object"}, loom_type=msgspec_type(_StateWithDefault))
_OPEN_STATE = StateShape(schema=None, loom_type=None)


class TestState:
    """``state``'s single decode, its own cap and the normalised mapping (T304)."""

    async def test_omitted_defaults_reach_the_engine_normalised_and_never_echo_back(
        self, agent_app: AgentAppFactory
    ) -> None:
        engine = RecordingScriptedEngine()
        async with agent_app(
            plans=[make_plan(AGENT, state=_SCHEMA_STATE)], engines={AGENT: engine}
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
        async with agent_app(plans=[make_plan(AGENT)]) as served:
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
            plans=[make_plan(AGENT, state=_SCHEMA_STATE)], engines={AGENT: engine}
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
        """AC-013: ``state``'s own cap, distinct from the prompt's."""
        # Small enough to stay under the *total* body cap
        # (max_prompt_bytes + max_state_bytes + BODY_OVERHEAD_BYTES), so the
        # generic body-size guard never fires first — only 'state''s own cap.
        async with agent_app(
            plans=[make_plan(AGENT, state=_OPEN_STATE)], max_state_bytes=32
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
            plans=[make_plan(AGENT, state=_OPEN_STATE)], max_prompt_bytes=32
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
            plans=[make_plan(AGENT, state=_SCHEMA_STATE)], engines={AGENT: engine}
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
            (AgentRunErrorCode.CONVERSATION_LOAD_TIMEOUT, 504),
            (AgentRunErrorCode.COST_NOT_MEASURABLE, 500),
        ],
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
        assert record.exc_info is not None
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
        """An SSE response whose frames arrive in script order, ending in the terminal event."""
        engine = ScriptedEngine(script=self._script())
        async with agent_app(engines={AGENT: engine}) as served:
            response = await served.client.post(
                f"{AGENTS_PREFIX}/{AGENT}/stream", json={"prompt": "p"}
            )

            assert (
                response.headers["content-type"].split(";")[0],
                SseBody(response.text).names(),
            ) == ("text/event-stream", ["text_delta", "final"])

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

    @staticmethod
    async def _abandon_stream_after_first_frame(app: FastAPI, path: str) -> None:
        """Drive one ``/stream`` request over ASGI and disconnect mid-run.

        ``httpx.ASGITransport`` buffers the whole response, so it cannot express
        a client that walks away; the raw ASGI call can. The disconnect is
        published only once a frame reached the wire, so the span is provably
        open when the stream is abandoned.
        """
        frame_sent = asyncio.Event()
        pending: list[dict[str, Any]] = [
            {"type": "http.request", "body": b'{"prompt": "p"}', "more_body": False}
        ]

        async def receive() -> dict[str, Any]:
            if pending:
                return pending.pop(0)
            await frame_sent.wait()
            return {"type": "http.disconnect"}

        async def send(message: Any) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                frame_sent.set()

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "root_path": "",
            "headers": [(b"content-type", b"application/json")],
            "client": ("testclient", 50000),
            "server": ("agents.test", 80),
        }
        await app(scope, receive, send)

    async def test_closes_the_span_when_the_client_abandons_the_stream(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A disconnect terminates the span: an abandoned stream leaks no open span."""
        recorder = EventCollector()
        # The second delta never arrives, so the run is still in flight — and
        # its span still open — when the client disconnects after the first.
        engine = ScriptedEngine(
            script=(
                TextDeltaEvent(text="Demand "),
                TextDeltaEvent(text="rose "),
                FinalEvent(output=DEFAULT_OUTPUT, usage=DEFAULT_USAGE),
            ),
            delays_ms=(0, 60_000, 0),
        )
        async with agent_app(
            engines={AGENT: engine}, observability=Observability([recorder])
        ) as served:
            await self._abandon_stream_after_first_frame(
                served.app, f"{AGENTS_PREFIX}/{AGENT}/stream"
            )

        agent_kinds = recorder.kinds(Scope.AGENT)
        assert agent_kinds[0] is EventKind.START
        assert agent_kinds[-1] in (EventKind.END, EventKind.ERROR)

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
        assert not [key for key in start.meta if key.startswith("gen_ai.usage.")]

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
        # Published as unknown rather than omitted in silence: a dashboard
        # summing the cost must be able to tell a total from a lower bound.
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

    @staticmethod
    async def _wait_for_status(
        client: httpx.AsyncClient, path: str, expected: str, *, budget_s: float = 0.5
    ) -> httpx.Response:
        """Poll the cached health until the background probe reports ``expected``."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget_s
        response = await client.get(path)
        while loop.time() < deadline and response.json().get("status") != expected:
            await asyncio.sleep(0.005)
            response = await client.get(path)
        return response

    async def test_omits_checks_when_the_caller_is_anonymous(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An anonymous caller gets the aggregate only (FR-029c)."""
        plan = make_plan(AGENT, capabilities=(make_mcp_capability(MCP_SERVER),))
        async with agent_app(plans=(plan,), middleware=()) as served:
            response = await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")

            assert "checks" not in response.json()

    async def test_reveals_no_dependency_when_the_caller_is_anonymous(
        self, agent_app: AgentAppFactory
    ) -> None:
        """No dependency identifier appears anywhere in the anonymous body."""
        plan = make_plan(AGENT, capabilities=(make_mcp_capability(MCP_SERVER),))
        async with agent_app(plans=(plan,), middleware=()) as served:
            body = (await served.client.get(f"{AGENTS_PREFIX}/{AGENT}/health")).text

            assert "tools.internal" not in body
            assert "mcp:" not in body

    async def test_returns_checks_when_the_caller_is_authenticated(
        self, agent_app: AgentAppFactory
    ) -> None:
        """A verified caller gets the per-dependency breakdown."""
        plan = make_plan(AGENT, capabilities=(make_mcp_capability(MCP_SERVER),))
        async with agent_app(plans=(plan,)) as served:
            response = await self._wait_for_status(
                served.client, f"{AGENTS_PREFIX}/{AGENT}/health", "ok"
            )

            assert "checks" in response.json()

    async def test_responds_503_when_the_agent_is_unavailable(
        self, agent_app: AgentAppFactory
    ) -> None:
        """An ``unavailable`` aggregate is reported with a 503 status."""
        engine = ScriptedEngine(health_status="unavailable")
        async with agent_app(engines={AGENT: engine}) as served:
            response = await self._wait_for_status(
                served.client, f"{AGENTS_PREFIX}/{AGENT}/health", "unavailable"
            )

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


_APP_MODULE = "loom_ai_containment_fixture_app"

_APP_SOURCE = '''\
"""Minimal discoverable app used by the ``loom.ai`` import-containment test."""

from __future__ import annotations

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class ContainmentRecord(BaseModel):
    __tablename__ = "ai_containment_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class ContainmentPingUseCase(UseCase[ContainmentRecord, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "pong"


class ContainmentPingInterface(RestInterface[str]):
    prefix = "/containment-ping"
    routes = (RestRoute(use_case=ContainmentPingUseCase, method="GET", path="/"),)
'''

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


def test_does_not_import_loom_ai_when_the_config_has_no_ai_section(tmp_path: Path) -> None:
    """Neither building nor describing an app without ``ai:`` imports ``loom.ai`` (T098, SC-013).

    Covers both routes into the pillar — ``create_app`` and the
    post-construction ``describe_fastapi_app`` — and runs in a clean
    interpreter so modules imported by unrelated suites inside the pytest
    process cannot mask the leak.
    """
    (tmp_path / _APP_MODULE).mkdir()
    (tmp_path / _APP_MODULE / "__init__.py").write_text(_APP_SOURCE, encoding="utf-8")
    config = {
        "app": {
            "name": "ai-containment-demo",
            "code_path": ".",
            "packages": [_APP_MODULE],
        },
        "stores": {
            "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
            "settings": {"cursors": {"signing": "ephemeral"}},
        },
    }
    config_path = tmp_path / "app.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(SRC.parent), str(tmp_path)])}

    result = subprocess.run(
        [sys.executable, "-c", _CONTAINMENT_SCRIPT, str(config_path)],
        capture_output=True,
        text=True,
        check=False,
        env=env,
        cwd=str(tmp_path),
    )

    assert result.returncode == 0, result.stderr
