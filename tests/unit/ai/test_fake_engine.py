"""Deterministic fake engine contract for ``loom.testing.agents`` (T039/T040).

Pins the two guarantees of the testing surface's ``FakeAgentEngine``:

* **T039 — byte-for-byte reproducibility**: two fresh instances built from the
  same script (or from no script at all) must produce ``msgspec``-identical
  bytes for both ``run()`` and the full ``run_stream()`` event sequence.
* **T040 — no network, no credentials**: the fake must never open a socket
  and must work with every provider API key stripped from the environment.
* **AC14 (006) — ``conversation`` is ignored**: passing a ``Conversation``
  changes neither the result nor the event list; the script is fixed.

These tests are written before the implementation exists; until
``src/loom/testing/agents.py`` lands they fail at collection with
``ImportError`` — that red state is expected.
"""

from __future__ import annotations

import socket
from collections.abc import Sequence
from typing import Any, NoReturn

import msgspec
import pytest

from loom.ai.abc import (
    AgentEvent,
    AgentResult,
    AgentUsage,
    Conversation,
    FinalEvent,
    HealthStatus,
    TextDeltaEvent,
    ToolCallEvent,
    ToolResultEvent,
)
from loom.core.identity import Identity
from loom.testing import FakeAgentEngine

_IDENTITY = Identity(subject="tester")
_PROMPT = "summarise the pipeline state"

_USAGE = AgentUsage(input_tokens=12, output_tokens=34, requests=2, duration_ms=56)

_SCRIPT: tuple[AgentEvent, ...] = (
    TextDeltaEvent(text="Consultando "),
    ToolCallEvent(tool="lookup", call_id="call-1", arguments={"query": "pipeline"}),
    ToolResultEvent(call_id="call-1", ok=True, summary="1 row"),
    TextDeltaEvent(text="listo."),
    FinalEvent(output={"answer": "all green"}, usage=_USAGE),
)

_OUTPUT: dict[str, Any] = {"answer": "all green"}

_CONVERSATION = Conversation(conversation_id="c", history=b"[]")


def _build_scripted_engine() -> FakeAgentEngine:
    """Build one engine from the shared fixed script."""
    return FakeAgentEngine(script=_SCRIPT, output=_OUTPUT)


async def _execute(engine: FakeAgentEngine) -> bytes:
    """Run the engine both ways and serialize everything observable to bytes."""
    result: AgentResult = await engine.run(_PROMPT, identity=_IDENTITY)
    events: list[AgentEvent] = []
    async with engine.run_stream(_PROMPT, identity=_IDENTITY) as stream:
        async for event in stream:
            events.append(event)
    return msgspec.json.encode({"result": result, "events": events})


class TestReproducibilityT039:
    """T039 — same script, same bytes; no clocks, no randomness."""

    async def test_run_and_stream_produce_identical_bytes_for_the_same_script(
        self,
    ) -> None:
        first = await _execute(_build_scripted_engine())
        second = await _execute(_build_scripted_engine())

        assert first == second

    async def test_the_stream_reproduces_the_script_exactly_when_a_script_is_given(
        self,
    ) -> None:
        engine = _build_scripted_engine()

        events: list[AgentEvent] = []
        async with engine.run_stream(_PROMPT, identity=_IDENTITY) as stream:
            async for event in stream:
                events.append(event)

        assert tuple(events) == _SCRIPT

    async def test_two_fresh_instances_produce_identical_bytes_with_no_script(
        self,
    ) -> None:
        first = await _execute(FakeAgentEngine(output=_OUTPUT))
        second = await _execute(FakeAgentEngine(output=_OUTPUT))

        assert first == second

    async def test_the_default_stream_ends_in_final_with_the_output_when_there_is_no_script(
        self,
    ) -> None:
        engine = FakeAgentEngine(output=_OUTPUT)

        events: list[AgentEvent] = []
        async with engine.run_stream(_PROMPT, identity=_IDENTITY) as stream:
            async for event in stream:
                events.append(event)

        assert isinstance(events[-1], FinalEvent)
        assert events[-1].output == _OUTPUT

    async def test_run_returns_the_scripts_output_when_the_script_ends_in_final(
        self,
    ) -> None:
        engine = _build_scripted_engine()

        result = await engine.run(_PROMPT, identity=_IDENTITY)

        assert result == AgentResult(output=_OUTPUT, usage=_USAGE)


class TestConversationIgnoredAC14:
    """AC14 — the fake accepts ``conversation=`` and replays the same script."""

    async def test_run_returns_the_same_result_when_conversation_is_passed(
        self,
    ) -> None:
        engine = _build_scripted_engine()

        with_conversation = await engine.run(
            _PROMPT, identity=_IDENTITY, conversation=_CONVERSATION
        )
        without_conversation = await engine.run(_PROMPT, identity=_IDENTITY)

        assert with_conversation == without_conversation

    async def test_run_stream_emits_the_same_events_when_conversation_is_passed(
        self,
    ) -> None:
        engine = _build_scripted_engine()

        with_conversation: list[AgentEvent] = []
        async with engine.run_stream(
            _PROMPT, identity=_IDENTITY, conversation=_CONVERSATION
        ) as stream:
            async for event in stream:
                with_conversation.append(event)
        without_conversation: list[AgentEvent] = []
        async with engine.run_stream(_PROMPT, identity=_IDENTITY) as stream:
            async for event in stream:
                without_conversation.append(event)

        assert with_conversation == without_conversation


class TestScriptMessages:
    """``run`` and ``run_stream`` agree on the terminal event's ``messages``."""

    async def test_run_returns_the_finals_messages_when_the_script_carries_them(self) -> None:
        script = (FinalEvent(output=_OUTPUT, usage=_USAGE, messages=b"[1]"),)
        engine = FakeAgentEngine(script=script)

        result = await engine.run(_PROMPT, identity=_IDENTITY, conversation=_CONVERSATION)
        async with engine.run_stream(_PROMPT, identity=_IDENTITY) as stream:
            events = [event async for event in stream]

        assert result.messages == b"[1]"
        assert isinstance(events[-1], FinalEvent)
        assert events[-1].messages == result.messages


class TestNoNetworkNoCredentialsT040:
    """T040 — the fake never opens sockets and needs no provider keys."""

    @pytest.fixture(autouse=True)
    def block_network(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Fail hard on any socket creation and strip provider credentials."""

        def _no_socket(*args: object, **kwargs: object) -> NoReturn:
            raise AssertionError("network access attempted")

        monkeypatch.setattr(socket.socket, "__init__", _no_socket)
        monkeypatch.setattr(socket, "create_connection", _no_socket)
        for key in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
            monkeypatch.delenv(key, raising=False)

    async def test_run_opens_no_sockets_while_the_network_is_blocked(self) -> None:
        engine = _build_scripted_engine()

        result = await engine.run(_PROMPT, identity=_IDENTITY)

        assert result.usage == _USAGE

    async def test_the_full_run_stream_opens_no_sockets_while_the_network_is_blocked(
        self,
    ) -> None:
        engine = _build_scripted_engine()

        events: list[AgentEvent] = []
        async with engine.run_stream(_PROMPT, identity=_IDENTITY) as stream:
            async for event in stream:
                events.append(event)

        assert len(events) == len(_SCRIPT)

    async def test_health_opens_no_sockets_while_the_network_is_blocked(self) -> None:
        engine = _build_scripted_engine()

        status: HealthStatus = await engine.health()

        assert status.status == "ok"

    async def test_the_default_script_works_without_provider_credentials(
        self,
    ) -> None:
        engine = FakeAgentEngine(output=_OUTPUT)

        result = await engine.run(_PROMPT, identity=_IDENTITY)

        assert result.output == _OUTPUT


def _typecheck_script_param(script: Sequence[AgentEvent]) -> FakeAgentEngine:
    """Pin that the constructor accepts any ``Sequence[AgentEvent]``."""
    return FakeAgentEngine(script=script, output=None)
