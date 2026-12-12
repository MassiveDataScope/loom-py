"""The ``on_output`` hook at run time (002 T5: AC5-AC12, AC14).

Every run goes through ``AgentHost`` over a ``ScriptedEngine``; the hook
use cases are real use cases executed by a real ``UseCaseExecutor`` over a
recording unit of work.  No network, no database, no model.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import math
import warnings
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any, Protocol

import anyio
import msgspec
import pytest

from loom.ai.abc import (
    AgentEvent,
    ErrorEvent,
    FinalEvent,
    TextDeltaEvent,
    ToolCallEvent,
    ToolResultEvent,
)
from loom.ai.compiler import AgentPlan, CompiledOutputHook
from loom.ai.errors import (
    HOOK_FAILED_MESSAGE,
    AgentCompilationError,
    AgentErrorCode,
    AgentRunErrorCode,
)
from loom.ai.event import AiEvent, AiKey
from loom.ai.execution import AgentHost, AgentRunError
from loom.ai.execution._turn import TurnCallbacks
from loom.core.command import Command
from loom.core.di import LoomContainer
from loom.core.errors import Forbidden
from loom.core.execution import ExecutionScope, execution_identity
from loom.core.identity import ANONYMOUS, Identity
from loom.core.use_case import Caller, Input, UseCase
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.keys import use_case_key
from loom.testing import make
from tests.helpers.agents import (
    TEST_POLICIES,
    UNHURRIED_POLICIES,
    CountingMcpClientFactory,
    RecordingDepsFactory,
    RecordingMcpSession,
    StubMcpClient,
    make_mcp_capability,
    make_mcp_servers,
    scripted_plan,
)
from tests.helpers.ai import (
    DEFAULT_USAGE,
    CountingEngineProvider,
    ScopedConsumer,
    ScriptedEngine,
    StreamConsumer,
    StubDepsFactory,
    default_script,
    make_ai_config,
)
from tests.helpers.loggers import CapturedLog

_AGENT = "incident-triage"
_ACME_OTHER = Identity(subject="acme-other", roles=("analyst",), mechanism="test")
_DENIED_MESSAGE = "the caller is not allowed to perform this operation"
_SHORT_BUDGET = msgspec.structs.replace(TEST_POLICIES, run_timeout_ms=30)


# ---------------------------------------------------------------------------
# Incident-triage hook use cases
# ---------------------------------------------------------------------------


class TriageReport(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Structured triage verdict an agent returns."""

    incident_ref: str
    severity: str
    confidence: float
    alerts: list[str] = []


class TriageRecorded(msgspec.Struct, frozen=True):
    """Result of recording one triage."""

    triage_id: str


@dataclass(frozen=True)
class RecordedCall:
    """One execution of a hook use case: the command it received and its caller."""

    command: Command
    caller: Identity


@dataclass
class Recorder:
    """Shared observer of every hook execution, resolved from the container.

    Attributes:
        calls: One entry per execution, in order.
        timeline: ``"hook"`` appended when a hook runs; tests append events.
        entered: Set when the first execution starts.
        gate: When set, an execution waits on it before completing.
        sleep_s: Time an execution sleeps before completing.
        failure: Exception an execution raises after its waits; a
            ``CancelledError`` here models a hook cancelling itself.
        winding_down: Set when a cut execution starts winding down.
        rollback_gate: When set, a cut execution holds its wind-down, as a
            slow rollback does, until it opens.
        cancelled_at: Loop time at which an execution observed
            ``CancelledError``; infinity while none has.
    """

    calls: list[RecordedCall] = field(default_factory=list)
    timeline: list[str] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    gate: asyncio.Event | None = None
    sleep_s: float = 0.0
    failure: BaseException | None = None
    winding_down: asyncio.Event = field(default_factory=asyncio.Event)
    rollback_gate: asyncio.Event | None = None
    cancelled_at: float = math.inf

    @property
    def cancelled(self) -> bool:
        """Whether an execution observed ``CancelledError``."""
        return self.cancelled_at < math.inf

    async def record(self, command: Command, caller: Identity) -> None:
        """Record one execution, honouring the configured gate, sleep and failure."""
        self.calls.append(RecordedCall(command=command, caller=caller))
        self.timeline.append("hook")
        self.entered.set()
        try:
            if self.gate is not None:
                await self.gate.wait()
            if self.sleep_s:
                await asyncio.sleep(self.sleep_s)
        except asyncio.CancelledError:
            self.cancelled_at = asyncio.get_running_loop().time()
            self.winding_down.set()
            if self.rollback_gate is not None:
                await self.rollback_gate.wait()
            raise
        if self.failure is not None:
            raise self.failure


class TriageCommand(Command, frozen=True, kw_only=True):
    """Typed output plus every context name the host offers."""

    output: TriageReport
    interaction_id: str
    subject: str
    mechanism: str
    agent: str
    provider: str
    model: str
    conversation_id: str | None = None


class AnswerCommand(Command, frozen=True, kw_only=True):
    """Untyped output plus the context names a spoofing test needs."""

    output: dict[str, Any]
    interaction_id: str
    subject: str
    conversation_id: str | None = None


class StrictCommand(Command, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Declares only ``output`` and ``interaction_id`` and refuses anything else."""

    output: dict[str, Any]
    interaction_id: str


@use_case_key("incidents.record_triage")
class RecordTriage(UseCase[Any, TriageRecorded]):
    """Records a typed triage report."""

    def __init__(self, recorder: Recorder) -> None:
        self._recorder = recorder

    async def execute(
        self, cmd: TriageCommand = Input(), caller: Identity = Caller()
    ) -> TriageRecorded:
        await self._recorder.record(cmd, caller)
        return TriageRecorded(triage_id=cmd.interaction_id)


@use_case_key("incidents.record_answer")
class RecordAnswer(UseCase[Any, TriageRecorded]):
    """Records an untyped answer."""

    def __init__(self, recorder: Recorder) -> None:
        self._recorder = recorder

    async def execute(
        self, cmd: AnswerCommand = Input(), caller: Identity = Caller()
    ) -> TriageRecorded:
        await self._recorder.record(cmd, caller)
        return TriageRecorded(triage_id=cmd.interaction_id)


@use_case_key("incidents.record_strict")
class RecordStrict(UseCase[Any, TriageRecorded]):
    """Records through a strict command."""

    def __init__(self, recorder: Recorder) -> None:
        self._recorder = recorder

    async def execute(
        self, cmd: StrictCommand = Input(), caller: Identity = Caller()
    ) -> TriageRecorded:
        await self._recorder.record(cmd, caller)
        return TriageRecorded(triage_id=cmd.interaction_id)


_COMMANDS: dict[type[UseCase[Any, Any]], type[Command]] = {
    RecordTriage: TriageCommand,
    RecordAnswer: AnswerCommand,
    RecordStrict: StrictCommand,
}


class HookedPlanFactory(Protocol):
    """Builds a plan whose ``on_output`` names *use_case*."""

    def __call__(self, use_case: type[UseCase[Any, Any]], **plan_kwargs: Any) -> AgentPlan:
        """Return the plan, with *plan_kwargs* passed to ``scripted_plan``."""
        ...


class HookHostFactory(Protocol):
    """Builds a host, not entered, serving *engine* as an agent whose hook is *use_case*."""

    def __call__(
        self,
        engine: ScriptedEngine,
        use_case: type[UseCase[Any, Any]],
        *,
        max_concurrent_runs: int = 8,
        **plan_kwargs: Any,
    ) -> AgentHost:
        """Return the host, with *plan_kwargs* passed to ``scripted_plan``."""
        ...


REPORT = TriageReport(incident_ref="INC-1", severity="high", confidence=0.71, alerts=["A-7"])


# ---------------------------------------------------------------------------
# Builders
# ---------------------------------------------------------------------------


def _tool_script(output: object) -> tuple[AgentEvent, ...]:
    """A run with one full tool cycle before its ``final``."""
    return (
        TextDeltaEvent(text="thinking"),
        ToolCallEvent(tool="sql_observability", call_id="c1", arguments={}),
        ToolResultEvent(call_id="c1", ok=True, summary="3 rows"),
        FinalEvent(output=output, usage=DEFAULT_USAGE),
    )


@pytest.fixture
def recorder(container: LoomContainer) -> Recorder:
    """Recorder the hook use cases resolve from the container."""
    recorder = Recorder()
    container.register_instance(Recorder, recorder)
    return recorder


@pytest.fixture
def hook_deps(container: LoomContainer) -> RecordingDepsFactory:
    """Deps factory serving the three hook use cases through a real executor."""
    return RecordingDepsFactory((RecordTriage, RecordAnswer, RecordStrict)).registered_in(container)


@pytest.fixture
def hooked_plan() -> HookedPlanFactory:
    """Build plans whose ``on_output`` names a hook use case, as the compiler would."""

    def build(use_case: type[UseCase[Any, Any]], **plan_kwargs: Any) -> AgentPlan:
        hook = CompiledOutputHook(
            usecase=str(getattr(use_case, "__use_case_key__", use_case.__name__)),
            use_case=use_case,
            accepted=frozenset(info.name for info in msgspec.structs.fields(_COMMANDS[use_case])),
        )
        return msgspec.structs.replace(scripted_plan(_AGENT, **plan_kwargs), on_output=hook)

    return build


@pytest.fixture
def hook_host(
    hook_deps: RecordingDepsFactory, container: LoomContainer, hooked_plan: HookedPlanFactory
) -> HookHostFactory:
    """Build hosts, not entered, serving one scripted agent through the hook use cases."""

    def build(
        engine: ScriptedEngine,
        use_case: type[UseCase[Any, Any]],
        *,
        max_concurrent_runs: int = 8,
        **plan_kwargs: Any,
    ) -> AgentHost:
        return AgentHost(
            plans=[hooked_plan(use_case, **plan_kwargs)],
            config=make_ai_config(max_concurrent_runs=max_concurrent_runs),
            engine_plugin=CountingEngineProvider(engines={_AGENT: engine}),
            deps=hook_deps,  # type: ignore[arg-type]
            container=container,
        )

    return build


# ---------------------------------------------------------------------------
# AC5, AC6 — execution, command shape, caller
# ---------------------------------------------------------------------------


class TestHookExecution:
    async def test_runs_the_hook_once_with_the_typed_output_when_the_run_completes(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """The command carries the validated output as the declared type plus the context."""
        engine = ScriptedEngine(script=default_script(REPORT))
        host = hook_host(engine, RecordTriage)

        async with host:
            result = await host.run(_AGENT, "prompt", identity=identity)

        assert len(recorder.calls) == 1
        command = recorder.calls[0].command
        assert isinstance(command, TriageCommand)
        assert command.output == REPORT
        assert command.subject == identity.subject
        assert command.mechanism == identity.mechanism
        assert command.agent == _AGENT
        assert command.provider == "fake"
        assert command.model == "fake-model"
        assert result.interaction_id is not None
        assert command.interaction_id == result.interaction_id
        assert result.hook_result == TriageRecorded(triage_id=result.interaction_id)
        assert result.output == REPORT

    async def test_delivers_the_output_as_a_dict_when_the_command_declares_it_so(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """A dict output reaches a ``dict[str, Any]`` field unchanged."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            await host.run(_AGENT, "prompt", identity=identity)

        command = recorder.calls[0].command
        assert isinstance(command, AnswerCommand)
        assert command.output == {"answer": "42"}

    async def test_a_subject_field_on_the_output_does_not_override_the_context(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """``subject`` inside the output stays nested; the command's is the caller's."""
        engine = ScriptedEngine(script=default_script({"answer": "42", "subject": "spoofed"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            await host.run(_AGENT, "prompt", identity=identity)

        command = recorder.calls[0].command
        assert isinstance(command, AnswerCommand)
        assert command.subject == identity.subject
        assert command.output["subject"] == "spoofed"

    async def test_feeds_a_strict_command_when_it_declares_only_output_and_interaction_id(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """The offered dict is filtered to the declared names before ``from_payload``."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordStrict)

        async with host:
            result = await host.run(_AGENT, "prompt", identity=identity)

        command = recorder.calls[0].command
        assert isinstance(command, StrictCommand)
        assert result.interaction_id is not None
        assert command == StrictCommand(
            output={"answer": "42"}, interaction_id=result.interaction_id
        )

    async def test_runs_the_hook_once_at_the_final_event_even_when_the_script_includes_tool_events(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """Tool events pass through untouched; the hook runs once, at the final event."""
        engine = ScriptedEngine(script=_tool_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            async for event in stream:
                recorder.timeline.append(type(event).__name__)

        assert len(recorder.calls) == 1
        assert recorder.timeline == [
            "TextDeltaEvent",
            "ToolCallEvent",
            "ToolResultEvent",
            "hook",
            "FinalEvent",
        ]

    async def test_runs_the_hook_as_the_verified_caller_when_there_is_identity(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
        hook_deps: RecordingDepsFactory,
    ) -> None:
        """``Caller()`` inside the use case is the run's identity."""
        engine = ScriptedEngine(script=default_script(REPORT))
        host = hook_host(engine, RecordTriage)

        async with host:
            await host.run(_AGENT, "prompt", identity=identity)

        assert recorder.calls[0].caller == identity

    @pytest.mark.usefixtures("hook_deps")
    async def test_runs_the_hook_as_the_identity_acting_not_the_run_s_caller(
        self,
        identity: Identity,
        recorder: Recorder,
        container: LoomContainer,
        hooked_plan: HookedPlanFactory,
    ) -> None:
        """A run context retained for one caller runs its hook as whoever acts."""
        turn = TurnCallbacks(
            plan=hooked_plan(RecordAnswer),
            identity=identity,
            interaction_id="acme-interaction",
            conversation_id=None,
            invoker=container.resolve(ApplicationInvoker),
        )

        async def final() -> AsyncIterator[AgentEvent]:
            yield FinalEvent(output={"answer": "42"}, usage=DEFAULT_USAGE)

        with ExecutionScope(_ACME_OTHER):
            events = [event async for event in turn.events(final())]

        assert [type(event) for event in events] == [FinalEvent]
        assert [call.caller for call in recorder.calls] == [_ACME_OTHER]

    async def test_runs_the_hook_as_anonymous_when_the_caller_is_anonymous(
        self,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """An anonymous run still records, with ``Caller()`` bound to ``ANONYMOUS``."""
        engine = ScriptedEngine(script=default_script(REPORT))
        host = hook_host(engine, RecordTriage)

        async with host:
            await host.run(_AGENT, "prompt", identity=ANONYMOUS)

        call = recorder.calls[0]
        assert call.caller == ANONYMOUS
        assert isinstance(call.command, TriageCommand)
        assert call.command.subject == ""

    async def test_names_the_interaction_id_with_no_hook_result_when_there_is_no_hook(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
        hook_deps: RecordingDepsFactory,
        container: LoomContainer,
    ) -> None:
        """Without a hook the run is still named; nothing is executed."""
        engine = ScriptedEngine()
        host = AgentHost(
            plans=[scripted_plan(_AGENT)],
            config=make_ai_config(),
            engine_plugin=CountingEngineProvider(engines={_AGENT: engine}),
            deps=hook_deps,  # type: ignore[arg-type]
            container=container,
        )

        async with host:
            result = await host.run(_AGENT, "prompt", identity=identity)

        assert result.interaction_id is not None
        assert len(result.interaction_id) == 32
        assert result.hook_result is None
        assert recorder.calls == []


# ---------------------------------------------------------------------------
# AC7, AC8 — failure mode and transaction boundary
# ---------------------------------------------------------------------------


class TestHookFailures:
    async def test_fails_with_hook_failed_without_the_detail_when_the_hook_raises(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        hook_host: HookHostFactory,
    ) -> None:
        """The caller gets the coded error and the id; the exception text stays server-side."""
        recorder.failure = ValueError("secret detail")
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)

        assert failure.value.code is AgentRunErrorCode.HOOK_FAILED
        assert failure.value.interaction_id is not None
        assert str(failure.value) == HOOK_FAILED_MESSAGE
        assert "secret detail" not in str(failure.value)
        assert hook_deps.uow.log == ["begin", "rollback"]
        assert engine.stream_count == 1

    async def test_fails_with_hook_failed_when_the_hook_cancels_itself(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """A hook ending in its own ``CancelledError`` is a hook failure, not a consumer exit."""
        recorder.failure = asyncio.CancelledError()
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)

        assert failure.value.code is AgentRunErrorCode.HOOK_FAILED
        assert failure.value.interaction_id is not None
        assert str(failure.value) == HOOK_FAILED_MESSAGE
        assert len(recorder.calls) == 1

    async def test_emits_a_single_error_with_no_final_when_the_hook_cancels_itself_in_stream(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """The stream closes with one ``error`` carrying the id and no ``final``."""
        recorder.failure = asyncio.CancelledError()
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            events = [event async for event in stream]

        terminal = [event for event in events if isinstance(event, ErrorEvent | FinalEvent)]
        assert len(terminal) == 1
        error = terminal[0]
        assert isinstance(error, ErrorEvent)
        assert error.code is AgentRunErrorCode.HOOK_FAILED
        assert error.interaction_id is not None
        assert error.message == HOOK_FAILED_MESSAGE

    async def test_emits_a_single_error_with_no_final_when_the_hook_raises_in_stream(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """The stream ends in one ``error`` event carrying the id, and no ``final``."""
        recorder.failure = ValueError("secret detail")
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            events = [event async for event in stream]

        terminal = [event for event in events if isinstance(event, ErrorEvent | FinalEvent)]
        assert len(terminal) == 1
        error = terminal[0]
        assert isinstance(error, ErrorEvent)
        assert error.code is AgentRunErrorCode.HOOK_FAILED
        assert error.interaction_id is not None
        assert "secret detail" not in error.message
        assert engine.stream_count == 1

    async def test_maps_forbidden_to_unauthorized_when_the_hooks_rules_refuse(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """An authorization denial keeps its meaning and its fixed text."""
        recorder.failure = Forbidden("triage of INC-1 is restricted")
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)

        assert failure.value.code is AgentRunErrorCode.UNAUTHORIZED
        assert str(failure.value) == _DENIED_MESSAGE
        assert failure.value.interaction_id is not None

    async def test_fails_with_hook_failed_when_the_hook_exceeds_tool_timeout_ms(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        hook_host: HookHostFactory,
    ) -> None:
        """A hook sleeping past the bound is cut and reported as ``HOOK_FAILED``."""
        recorder.sleep_s = 5.0
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(
            engine,
            RecordAnswer,
            policies=msgspec.structs.replace(TEST_POLICIES, tool_timeout_ms=50),
        )
        loop = asyncio.get_running_loop()

        async with host:
            started = loop.time()
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)
            elapsed = loop.time() - started

        assert failure.value.code is AgentRunErrorCode.HOOK_FAILED
        assert elapsed < 2.0, f"the hook was not bounded: {elapsed:.3f}s"
        assert recorder.cancelled is True
        # The cut hook is cancelled and the executor rolls back on ``BaseException``,
        # so the unit of work it had begun is closed.
        assert hook_deps.uow.log == ["begin", "rollback"]

    async def test_commits_the_transaction_when_the_hook_finishes(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        hook_host: HookHostFactory,
    ) -> None:
        """A successful hook is one ``begin → commit`` through the executor."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            await host.run(_AGENT, "prompt", identity=identity)

        assert hook_deps.uow.log == ["begin", "commit"]
        assert len(recorder.calls) == 1


# ---------------------------------------------------------------------------
# AC9 — only completed runs fire the hook
# ---------------------------------------------------------------------------


class TestIncompleteRuns:
    async def test_does_not_run_the_hook_when_the_engine_ends_in_error(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """An engine failure passes through with the id and runs no hook."""
        engine = ScriptedEngine(
            script=(make(ErrorEvent, code=AgentRunErrorCode.PROVIDER_UNAVAILABLE),)
        )
        host = hook_host(engine, RecordAnswer)

        async with host:
            async with host.run_stream(_AGENT, "prompt", identity=identity) as stream:
                events = [event async for event in stream]
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)

        error = events[-1]
        assert isinstance(error, ErrorEvent)
        assert error.code is AgentRunErrorCode.PROVIDER_UNAVAILABLE
        assert error.interaction_id is not None
        assert failure.value.interaction_id is not None
        assert recorder.calls == []

    async def test_does_not_run_the_hook_when_the_run_exceeds_its_budget(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """A ``RUN_TIMEOUT`` breach is terminal, named, and runs no hook."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}), delays_ms=(0, 400))
        host = hook_host(engine, RecordAnswer, policies=_SHORT_BUDGET)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            events = [event async for event in stream]

        error = events[-1]
        assert isinstance(error, ErrorEvent)
        assert error.code is AgentRunErrorCode.RUN_TIMEOUT
        assert error.interaction_id is not None
        assert recorder.calls == []

    async def test_does_not_run_the_hook_when_the_consumer_abandons_the_stream(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        hook_host: HookHostFactory,
    ) -> None:
        """Leaving after the first delta closes the generators; nothing is recorded."""
        engine = ScriptedEngine(delays_ms=(0, 60_000))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            async for event in stream:
                assert isinstance(event, TextDeltaEvent)
                break

        assert recorder.calls == []
        assert hook_deps.uow.log == []

    async def test_unwinds_the_iterator_when_a_scope_abandons_the_run(
        self, identity: Identity, hook_host: HookHostFactory, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000))
        host = hook_host(engine, RecordAnswer)
        consumer = ScopedConsumer()

        async with host, asyncio.timeout(5):
            task = asyncio.create_task(
                consumer.consume(host.run(_AGENT, "prompt", identity=identity))
            )
            await engine.started.wait()
            consumer.scope.cancel()
            await task

        abandoned = AiEvent.RUN_ABANDONED_AT_BOUND in CapturedLog(caplog).messages
        assert (engine.cancel_count, engine.unwound, engine.closed, abandoned) == (
            1,
            True,
            True,
            False,
        )

    async def test_closes_with_provider_unavailable_when_the_engine_emits_no_terminal_event(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """A stream exhausted without a terminal event still ends named; no hook runs."""
        engine = ScriptedEngine(script=(TextDeltaEvent(text="ok"),))
        host = hook_host(engine, RecordAnswer)

        async with host:
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)

        assert failure.value.code is AgentRunErrorCode.PROVIDER_UNAVAILABLE
        assert failure.value.interaction_id is not None
        assert _AGENT in str(failure.value)
        assert recorder.calls == []

    async def test_emits_a_single_error_when_the_engine_emits_no_terminal_event_in_stream(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """Exactly one ``error`` event closes the stream, carrying the id."""
        engine = ScriptedEngine(script=(TextDeltaEvent(text="ok"),))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            events = [event async for event in stream]

        terminal = [event for event in events if isinstance(event, ErrorEvent | FinalEvent)]
        assert len(terminal) == 1
        error = terminal[0]
        assert isinstance(error, ErrorEvent)
        assert error.code is AgentRunErrorCode.PROVIDER_UNAVAILABLE
        assert error.interaction_id is not None
        assert recorder.calls == []


# ---------------------------------------------------------------------------
# AC10 — cancellation during the hook
# ---------------------------------------------------------------------------


_TIGHT_BUDGET_MS = 200
_TIGHT_BUDGET_S = _TIGHT_BUDGET_MS / 1000
_LOOP_TURNS = 20


class TestCancellationDuringTheHook:
    @pytest.fixture
    def single_slot_host(self, hook_host: HookHostFactory) -> AgentHost:
        """One answer-recording agent admitting a single run at a time."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        return hook_host(engine, RecordAnswer, max_concurrent_runs=1)

    @pytest.fixture
    def tight_host(self, hook_host: HookHostFactory, recorder: Recorder) -> AgentHost:
        """The same agent with a hook bounded at ``_TIGHT_BUDGET_MS`` that never ends on its own."""
        recorder.gate = asyncio.Event()
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        policies = msgspec.structs.replace(TEST_POLICIES, tool_timeout_ms=_TIGHT_BUDGET_MS)
        return hook_host(engine, RecordAnswer, policies=policies)

    @pytest.mark.parametrize(
        "cancellations", [("first",), ("first", "second")], ids=["once", "twice"]
    )
    async def test_commits_once_and_frees_the_slot_when_the_consumer_is_cancelled(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        single_slot_host: AgentHost,
        cancellations: tuple[str, ...],
    ) -> None:
        """The hook outlives its consumer and commits; the consumer gets its first cancel."""
        recorder.gate = asyncio.Event()
        host = single_slot_host

        async with host:
            consumer = asyncio.create_task(host.run(_AGENT, "prompt", identity=identity))
            await recorder.entered.wait()
            for message in cancellations:
                consumer.cancel(message)
                await asyncio.sleep(0)
            recorder.gate.set()
            with pytest.raises(asyncio.CancelledError, match="^first$"):
                await consumer
            recorder.gate = None
            await host.run(_AGENT, "prompt", identity=identity)

        assert hook_deps.uow.log == ["begin", "commit", "begin", "commit"]

    @pytest.mark.parametrize(
        ("while_the_hook_runs", "while_it_winds_down"),
        [(("first",), ()), (("first", "second", "third"), ()), ((), ("first", "second"))],
        ids=["before-the-deadline", "during-the-hook", "during-the-rollback"],
    )
    async def test_returns_only_once_the_cut_hook_has_wound_down(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        tight_host: AgentHost,
        while_the_hook_runs: tuple[str, ...],
        while_it_winds_down: tuple[str, ...],
    ) -> None:
        """Whenever the consumer is cancelled, it waits for the cut hook's rollback to finish."""
        recorder.rollback_gate = asyncio.Event()

        async with tight_host:
            consumer = asyncio.create_task(tight_host.run(_AGENT, "prompt", identity=identity))
            await recorder.entered.wait()
            for message in while_the_hook_runs:
                consumer.cancel(message)
                await asyncio.sleep(0)
            await recorder.winding_down.wait()
            for message in while_it_winds_down:
                consumer.cancel(message)
                await asyncio.sleep(0)
            await asyncio.sleep(0.01)
            waited_for_the_rollback = not consumer.done()
            recorder.rollback_gate.set()
            with pytest.raises(asyncio.CancelledError, match="^first$"):
                await consumer

        assert (waited_for_the_rollback, hook_deps.uow.log) == (True, ["begin", "rollback"])

    async def test_cuts_the_hook_at_its_deadline_however_often_the_consumer_is_cancelled(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        tight_host: AgentHost,
    ) -> None:
        """Cancels arriving faster than the budget neither restart nor shorten it."""
        loop = asyncio.get_running_loop()

        async with tight_host:
            earliest_cut = loop.time() + _TIGHT_BUDGET_S
            consumer = asyncio.create_task(tight_host.run(_AGENT, "prompt", identity=identity))
            await recorder.entered.wait()
            async with asyncio.timeout(_TIGHT_BUDGET_S * 10):
                while not recorder.winding_down.is_set():
                    consumer.cancel("again")
                    await asyncio.sleep(_TIGHT_BUDGET_S / 4)
            with pytest.raises(asyncio.CancelledError, match="^again$"):
                await consumer

        assert (recorder.cancelled_at >= earliest_cut, hook_deps.uow.log) == (
            True,
            ["begin", "rollback"],
        )

    async def test_holds_the_cancellation_without_redelivery_when_an_anyio_scope_cancels(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        single_slot_host: AgentHost,
    ) -> None:
        """A cancelled scope re-cancels at every checkpoint, as a server on disconnect; no spin."""
        recorder.gate = asyncio.Event()
        consumer = ScopedConsumer()

        async with single_slot_host:
            task = asyncio.create_task(
                consumer.consume(single_slot_host.run(_AGENT, "prompt", identity=identity))
            )
            await recorder.entered.wait()
            consumer.scope.cancel()
            await asyncio.sleep(0.01)
            cancels_once_held = task.cancelling()
            await asyncio.sleep(0.02)
            cancels_later = task.cancelling()
            recorder.gate.set()
            await task

        assert (cancels_later, consumer.scope.cancelled_caught, hook_deps.uow.log) == (
            cancels_once_held,
            True,
            ["begin", "commit"],
        )

    async def test_keeps_the_first_cancellation_when_a_scope_cancels_after_it(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        single_slot_host: AgentHost,
    ) -> None:
        """A direct cancel held first wins over a scope cancelled later; the hook commits."""
        recorder.gate = asyncio.Event()
        consumer = ScopedConsumer()

        async with single_slot_host:
            task = asyncio.create_task(
                consumer.consume(single_slot_host.run(_AGENT, "prompt", identity=identity))
            )
            await recorder.entered.wait()
            task.cancel("first")
            await asyncio.sleep(0)
            consumer.scope.cancel()
            recorder.gate.set()
            with pytest.raises(asyncio.CancelledError, match="^first$"):
                await task

        assert hook_deps.uow.log == ["begin", "commit"]

    async def test_waits_for_the_rollback_when_an_anyio_scope_cancels_while_it_winds_down(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        tight_host: AgentHost,
    ) -> None:
        """A scope cancelled during the grace re-cancels at every checkpoint; the wait holds."""
        recorder.rollback_gate = asyncio.Event()
        consumer = ScopedConsumer()

        async with tight_host:
            task = asyncio.create_task(
                consumer.consume(tight_host.run(_AGENT, "prompt", identity=identity))
            )
            await recorder.winding_down.wait()
            consumer.scope.cancel()
            await asyncio.sleep(0)
            cancels_once_held = task.cancelling()
            for _ in range(_LOOP_TURNS):
                await asyncio.sleep(0)
            cancels_later = task.cancelling()
            waited_for_the_rollback = not task.done()
            recorder.rollback_gate.set()
            await task

        assert (
            cancels_later,
            waited_for_the_rollback,
            consumer.scope.cancelled_caught,
            hook_deps.uow.log,
        ) == (cancels_once_held, True, True, ["begin", "rollback"])


# ---------------------------------------------------------------------------
# AC11 — streaming order
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("recorder")
class TestRunIsolation:
    async def test_deadline_reports_timeout_while_the_engine_unwinds(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), unwind_ms=80)
        host = hook_host(engine, RecordAnswer, policies=_SHORT_BUDGET)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as events,
        ):
            seen = [event async for event in events]
            assert len(seen) == 2
            assert isinstance(seen[0], TextDeltaEvent)
            assert isinstance(seen[1], ErrorEvent)
            assert (seen[1].code, engine.unwound) == (AgentRunErrorCode.RUN_TIMEOUT, False)

        assert (engine.cancel_count, engine.unwound, engine.closed, type(engine.close_cause)) == (
            1,
            True,
            True,
            asyncio.CancelledError,
        )

    async def test_a_deadline_passed_while_the_consumer_lagged_stops_the_next_pull(
        self, identity: Identity, hook_host: HookHostFactory, recorder: Recorder
    ) -> None:
        deltas = [make(TextDeltaEvent, text=str(position)) for position in range(20)]
        engine = ScriptedEngine(script=[*deltas, make(FinalEvent, output={"answer": "42"})])
        host = hook_host(engine, RecordAnswer, policies=_SHORT_BUDGET)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as events,
        ):
            first = await anext(events)
            await asyncio.sleep(0.06)
            seen = [first, *[event async for event in events]]

        assert seen[:-1] == deltas[: len(seen) - 1]
        assert isinstance(seen[-1], ErrorEvent)
        assert (seen[-1].code, recorder.calls) == (AgentRunErrorCode.RUN_TIMEOUT, [])

    async def test_the_timeout_follows_the_events_queued_before_it(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        deltas = [make(TextDeltaEvent, text=str(position)) for position in range(3)]
        engine = ScriptedEngine(
            script=[*deltas, make(FinalEvent, output={"answer": "42"})], delays_ms=(0, 0, 0, 60_000)
        )
        host = hook_host(engine, RecordAnswer, policies=_SHORT_BUDGET)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as events,
        ):
            await engine.closing.wait()
            seen = [event async for event in events]

        assert seen[:-1] == deltas
        assert isinstance(seen[-1], ErrorEvent)
        assert seen[-1].code == AgentRunErrorCode.RUN_TIMEOUT

    async def test_leaving_before_reading_the_timeout_does_not_recancel(
        self, identity: Identity, hook_host: HookHostFactory, close_gate: asyncio.Event
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), close_gate=close_gate)
        host = hook_host(engine, RecordAnswer, policies=_SHORT_BUDGET)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as events,
        ):
            await anext(events)
            await engine.closing.wait()
            asyncio.get_running_loop().call_soon(close_gate.set)

        assert engine.cancel_count == 1

    async def test_deadline_does_not_recancel_after_the_consumer_leaves(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), unwind_ms=80)
        policies = msgspec.structs.replace(TEST_POLICIES, run_timeout_ms=40)
        host = hook_host(engine, RecordAnswer, policies=policies)
        consumer = StreamConsumer(host.run_stream(_AGENT, "prompt", identity=identity))

        async with host:
            await consumer.read_first_event()

        assert (engine.cancel_count, engine.unwound) == (1, True)

    async def test_deadline_abandons_a_stalled_close_without_cancelling_again(
        self,
        identity: Identity,
        hook_host: HookHostFactory,
        close_gate: asyncio.Event,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), close_gate=close_gate)
        policies = msgspec.structs.replace(TEST_POLICIES, run_timeout_ms=30, tool_timeout_ms=10)
        host = hook_host(engine, RecordAnswer, policies=policies)

        async with host, asyncio.timeout(5):
            task = asyncio.create_task(host.run(_AGENT, "prompt", identity=identity))
            await engine.closing.wait()
            try:
                with pytest.raises(AgentRunError) as failure:
                    await task
                assert failure.value.code is AgentRunErrorCode.RUN_TIMEOUT
            finally:
                close_gate.set()

        abandoned = CapturedLog(caplog).named(AiEvent.RUN_ABANDONED_AT_BOUND)
        assert (engine.cancel_count, len(abandoned)) == (1, 1)

    async def test_deadline_does_not_apply_to_the_hook(
        self, identity: Identity, hook_host: HookHostFactory, recorder: Recorder
    ) -> None:
        recorder.sleep_s = 0.06
        host = hook_host(ScriptedEngine(), RecordAnswer, policies=_SHORT_BUDGET)

        async with host:
            result = await host.run(_AGENT, "prompt", identity=identity)

        assert isinstance(result.hook_result, TriageRecorded)

    async def test_logs_a_final_event_from_an_engine_that_swallows_deadline_cancellation(
        self,
        identity: Identity,
        hook_host: HookHostFactory,
        recorder: Recorder,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        engine = ScriptedEngine(
            delays_ms=(0, 60_000), event_after_cancel=make(FinalEvent, output={"answer": "42"})
        )
        host = hook_host(engine, RecordAnswer, policies=_SHORT_BUDGET)

        async with host:
            with pytest.raises(AgentRunError) as failure:
                await host.run(_AGENT, "prompt", identity=identity)

        logged = CapturedLog(caplog).exception_types(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT)
        assert (failure.value.code, logged, recorder.calls) == (
            AgentRunErrorCode.RUN_TIMEOUT,
            [anyio.ClosedResourceError],
            [],
        )

    async def test_logs_a_stalled_close_at_the_bound(
        self,
        identity: Identity,
        stalled_close_host: tuple[AgentHost, ScriptedEngine],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        host, engine = stalled_close_host
        loop = asyncio.get_running_loop()

        async with host, asyncio.timeout(5):
            async with host.run_stream("stalled", "prompt", identity=identity) as events:
                await anext(events)
                started = loop.time()
            elapsed = loop.time() - started
            await engine.closing.wait()

        entries = [
            (level, fields[AiKey.AGENT], bool(fields[AiKey.INTERACTION]))
            for event, level, fields, _ in CapturedLog(caplog).entries
            if event == AiEvent.RUN_ABANDONED_AT_BOUND
        ]
        assert (entries, elapsed >= 2.01, engine.cancel_count) == (
            [(logging.WARNING, "stalled", True)],
            True,
            1,
        )

    async def test_cancels_a_finished_run_once_when_its_close_outlives_the_bound(
        self,
        identity: Identity,
        hook_host: HookHostFactory,
        close_gate: asyncio.Event,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        engine = ScriptedEngine(script=default_script()[1:], close_gate=close_gate)
        host = hook_host(
            engine,
            RecordAnswer,
            policies=msgspec.structs.replace(TEST_POLICIES, tool_timeout_ms=10),
        )

        async with host, asyncio.timeout(5):
            async with host.run_stream(_AGENT, "prompt", identity=identity) as events:
                await anext(events)
            while engine.cancel_count == 0:
                await asyncio.sleep(0)

        abandoned = CapturedLog(caplog).named(AiEvent.RUN_ABANDONED_AT_BOUND)
        assert (engine.cancel_count, len(abandoned)) == (1, 1)

    async def test_frees_the_slot_when_close_stalls(
        self, identity: Identity, stalled_close_host: tuple[AgentHost, ScriptedEngine]
    ) -> None:
        host, _ = stalled_close_host
        consumer = StreamConsumer(host.run_stream("stalled", "prompt", identity=identity))

        async with host, asyncio.timeout(5):
            await consumer.read_first_event()
            result = await host.run("ready", "prompt", identity=identity)

        assert result.output == {"answer": "42"}

    async def test_closes_an_engine_that_holds_a_scope_after_a_normal_run(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        engine = ScriptedEngine(holds_scope=True)
        host = hook_host(engine, RecordAnswer)

        async with host:
            await host.run(_AGENT, "prompt", identity=identity)

        assert engine.closed

    async def test_closes_an_engine_that_holds_a_scope_after_scope_cancellation(
        self, identity: Identity, hook_host: HookHostFactory, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = ScriptedEngine(holds_scope=True, delays_ms=(0, 60_000))
        host = hook_host(engine, RecordAnswer)
        consumer = ScopedConsumer()

        async with host, asyncio.timeout(5):
            task = asyncio.create_task(
                consumer.consume(host.run(_AGENT, "prompt", identity=identity))
            )
            await engine.started.wait()
            consumer.scope.cancel()
            await task

        failures = CapturedLog(caplog).named(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT)
        assert (engine.cancel_count, engine.closed, failures) == (1, True, [])

    async def test_leaving_after_the_final_event_preserves_engine_close(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        engine = ScriptedEngine(script=default_script()[1:])
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as events:
            assert isinstance(await anext(events), FinalEvent)

        assert (engine.unwound, engine.closed, engine.close_cause) == (True, True, None)

    async def test_raising_the_error_event_preserves_engine_close(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        event = make(ErrorEvent, code=AgentRunErrorCode.PROVIDER_UNAVAILABLE, message="unavailable")
        engine = ScriptedEngine(script=[event])
        host = hook_host(engine, RecordAnswer)

        async with host:
            with pytest.raises(AgentRunError, match="^unavailable$"):
                await host.run(_AGENT, "prompt", identity=identity)

        assert (engine.unwound, engine.closed, engine.close_cause) == (True, True, None)

    @pytest.mark.filterwarnings(
        "error::ResourceWarning", "error::pytest.PytestUnraisableExceptionWarning"
    )
    async def test_closes_the_outbox_when_the_consumer_leaves_before_the_run_starts(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        host = hook_host(ScriptedEngine(), RecordAnswer)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ResourceWarning)
            gc.collect()

        async with host, host.run_stream(_AGENT, "prompt", identity=identity):
            pass
        gc.collect()

    async def test_logs_the_close_failure_when_the_consumer_leaves_early(
        self, identity: Identity, hook_host: HookHostFactory, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), close_failure=RuntimeError("close failed"))
        host = hook_host(engine, RecordAnswer)
        consumer = StreamConsumer(host.run_stream(_AGENT, "prompt", identity=identity))

        async with host:
            await consumer.read_first_event()

        assert CapturedLog(caplog).exception_types(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT) == [
            RuntimeError
        ]

    async def test_logs_the_close_failure_when_the_consumer_leaves_after_the_final_event(
        self, identity: Identity, hook_host: HookHostFactory, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = ScriptedEngine(
            script=default_script()[1:], close_failure=RuntimeError("close failed")
        )
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as events:
            await anext(events)

        assert CapturedLog(caplog).exception_types(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT) == [
            RuntimeError
        ]

    async def test_logs_a_buffered_failure_the_consumer_did_not_retrieve(
        self, identity: Identity, hook_host: HookHostFactory, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = ScriptedEngine(script=default_script()[:1], failure=RuntimeError("script failed"))
        host = hook_host(engine, RecordAnswer)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as events,
        ):
            await engine.closing.wait()
            await anext(events)

        assert CapturedLog(caplog).exception_types(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT) == [
            RuntimeError
        ]

    async def test_engine_exits_without_an_exception_when_the_run_is_exhausted(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        engine = ScriptedEngine()
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as events:
            async for _ in events:
                pass

        assert engine.close_cause is None

    @pytest.mark.parametrize("error_type", [RuntimeError, TimeoutError], ids=["runtime", "timeout"])
    async def test_engine_exit_receives_the_run_failure(
        self,
        identity: Identity,
        hook_host: HookHostFactory,
        caplog: pytest.LogCaptureFixture,
        error_type: type[Exception],
    ) -> None:
        failure = error_type("script failed")
        engine = ScriptedEngine(script=default_script()[:1], failure=failure)
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as events:
            await anext(events)
            with pytest.raises(error_type, match="script failed"):
                await anext(events)

        assert (
            engine.close_cause,
            CapturedLog(caplog).named(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT),
        ) == (
            failure,
            [],
        )

    async def test_engine_exit_receives_the_cancellation_when_the_consumer_leaves(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as events:
            await anext(events)

        assert type(engine.close_cause) is asyncio.CancelledError

    async def test_the_engine_stops_sixteen_events_ahead_plus_the_one_it_holds(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        delta = make(TextDeltaEvent, text="delta")
        engine = ScriptedEngine(script=(delta,) * 32)
        host = hook_host(engine, RecordAnswer)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as events,
        ):
            await anext(events)
            expected = 1 + 16 + 1
            while len(engine.emitted) < expected:
                await asyncio.sleep(0)
            for _ in range(_LOOP_TURNS):
                await asyncio.sleep(0)
            emitted = len(engine.emitted)

        assert emitted == expected

    async def test_the_stream_body_acts_as_the_caller_and_restores_the_prior_identity(
        self, identity: Identity, hook_host: HookHostFactory
    ) -> None:
        consumer = make(Identity, subject="consumer", mechanism="test")
        host = hook_host(ScriptedEngine(), RecordAnswer)

        with ExecutionScope(consumer):
            async with host, host.run_stream(_AGENT, "prompt", identity=identity):
                acting = execution_identity()
            restored = execution_identity()

        assert (acting, restored) == (identity, consumer)

    @pytest.mark.parametrize(
        "body_failure", [None, RuntimeError("consumer failed")], ids=["normal", "body-failed"]
    )
    async def test_keeps_the_first_cancellation_that_arrives_while_the_run_closes(
        self,
        identity: Identity,
        hook_host: HookHostFactory,
        close_gate: asyncio.Event,
        body_failure: Exception | None,
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), close_gate=close_gate)
        host = hook_host(engine, RecordAnswer, policies=UNHURRIED_POLICIES)
        consumer = StreamConsumer(host.run_stream(_AGENT, "prompt", identity=identity))

        async with host, asyncio.timeout(5):
            task = asyncio.create_task(consumer.read_first_event(body_failure))
            await engine.closing.wait()
            task.cancel("first")
            await asyncio.sleep(0)
            task.cancel("second")
            close_gate.set()
            with pytest.raises(asyncio.CancelledError, match="^first$") as caught:
                await task

        assert (caught.value.__cause__, engine.cancel_count) == (body_failure, 1)

    async def test_returns_the_result_when_the_close_outlives_the_bound(
        self, identity: Identity, hook_host: HookHostFactory, close_gate: asyncio.Event
    ) -> None:
        engine = ScriptedEngine(script=default_script()[1:], close_gate=close_gate)
        host = hook_host(
            engine,
            RecordAnswer,
            policies=msgspec.structs.replace(TEST_POLICIES, tool_timeout_ms=10),
        )

        async with host, asyncio.timeout(5):
            result = await host.run(_AGENT, "prompt", identity=identity)

        assert result.output == {"answer": "42"}

    async def test_logs_the_failure_of_an_abandoned_run_once_it_ends(
        self,
        identity: Identity,
        hook_host: HookHostFactory,
        close_gate: asyncio.Event,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        engine = ScriptedEngine(
            script=default_script()[1:],
            close_gate=close_gate,
            close_failure=RuntimeError("close failed"),
        )
        host = hook_host(
            engine,
            RecordAnswer,
            policies=msgspec.structs.replace(TEST_POLICIES, tool_timeout_ms=10),
        )
        log = CapturedLog(caplog)

        async with host, asyncio.timeout(5):
            result = await host.run(_AGENT, "prompt", identity=identity)
            close_gate.set()
            while not log.named(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT):
                await asyncio.sleep(0)

        assert (
            log.exception_types(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT),
            [
                (fields[AiKey.AGENT], fields[AiKey.INTERACTION])
                for fields in log.named(AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT)
            ],
        ) == ([RuntimeError], [(_AGENT, result.interaction_id)])

    async def test_a_scope_cancelled_while_the_run_closes_wins_over_the_body_failure(
        self, identity: Identity, hook_host: HookHostFactory, close_gate: asyncio.Event
    ) -> None:
        engine = ScriptedEngine(delays_ms=(0, 60_000), close_gate=close_gate)
        host = hook_host(engine, RecordAnswer, policies=UNHURRIED_POLICIES)
        stream = StreamConsumer(host.run_stream(_AGENT, "prompt", identity=identity))
        consumer = ScopedConsumer()

        async with host, asyncio.timeout(5):
            task = asyncio.create_task(
                consumer.consume(stream.read_first_event(RuntimeError("body failed")))
            )
            await engine.closing.wait()
            consumer.scope.cancel()
            close_gate.set()
            await task

        assert consumer.scope.cancelled_caught


class TestOrderInStream:
    async def test_commits_the_hook_when_the_consumer_never_pulls_the_final_event(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_deps: RecordingDepsFactory,
        hook_host: HookHostFactory,
    ) -> None:
        recorder.gate = asyncio.Event()
        host = hook_host(ScriptedEngine(), RecordAnswer)

        async with (
            host,
            asyncio.timeout(5),
            host.run_stream(_AGENT, "prompt", identity=identity) as stream,
        ):
            await anext(stream)
            await recorder.entered.wait()
            recorder.gate.set()

        assert hook_deps.uow.log == ["begin", "commit"]

    async def test_runs_the_hook_before_delivering_final_when_it_streams(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """The record exists before the consumer sees ``final``, which carries the result."""
        engine = ScriptedEngine(script=default_script(REPORT))
        host = hook_host(engine, RecordTriage)

        final: object = None
        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            async for event in stream:
                recorder.timeline.append(type(event).__name__)
                final = event

        assert recorder.timeline == ["TextDeltaEvent", "hook", "FinalEvent"]
        assert isinstance(final, FinalEvent)
        assert final.interaction_id is not None
        assert final.hook_result == TriageRecorded(triage_id=final.interaction_id)


# ---------------------------------------------------------------------------
# AC12 (runtime half) — conversation_id
# ---------------------------------------------------------------------------


class TestConversationId:
    async def test_delivers_the_conversation_id_to_the_command_when_it_is_given(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """The opaque value is copied verbatim into the command."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            await host.run(_AGENT, "prompt", identity=identity, conversation_id="c-42")

        command = recorder.calls[0].command
        assert isinstance(command, AnswerCommand)
        assert command.conversation_id == "c-42"

    async def test_delivers_none_when_no_conversation_id_is_given(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """Absent means ``None``; the host never invents one."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host, host.run_stream(_AGENT, "prompt", identity=identity) as stream:
            events = [event async for event in stream]

        command = recorder.calls[0].command
        assert isinstance(command, AnswerCommand)
        assert command.conversation_id is None
        assert isinstance(events[-1], FinalEvent)

    async def test_refuses_with_value_error_when_the_conversation_id_exceeds_the_limit(
        self,
        identity: Identity,
        recorder: Recorder,
        hook_host: HookHostFactory,
    ) -> None:
        """An out-of-bound value is a programming error, refused before admission."""
        engine = ScriptedEngine(script=default_script({"answer": "42"}))
        host = hook_host(engine, RecordAnswer)

        async with host:
            with pytest.raises(ValueError, match="conversation_id"):
                await host.run(_AGENT, "prompt", identity=identity, conversation_id="x" * 129)
            with pytest.raises(ValueError, match="conversation_id"):
                async with host.run_stream(_AGENT, "prompt", identity=identity, conversation_id=""):
                    pass
            await host.run(_AGENT, "prompt", identity=identity, conversation_id="x" * 128)

        assert engine.stream_count == 1
        assert len(recorder.calls) == 1


# ---------------------------------------------------------------------------
# AC14 — start-up probe
# ---------------------------------------------------------------------------


class TestStartupProbe:
    async def test_refuses_startup_when_there_is_a_hook_and_the_container_holds_no_invoker(
        self,
        deps: StubDepsFactory,
        container: LoomContainer,
        lifecycle_log: list[str],
        hooked_plan: HookedPlanFactory,
    ) -> None:
        """The probe names the agents and runs before any client opens."""
        clients = {
            "tools": StubMcpClient(label="tools", session=RecordingMcpSession(), log=lifecycle_log)
        }
        plan = hooked_plan(RecordAnswer, capabilities=(make_mcp_capability("tools"),))
        host = AgentHost(
            plans=[plan],
            config=make_ai_config(mcp_servers=make_mcp_servers("tools")),
            engine_plugin=CountingEngineProvider(),
            deps=deps,
            container=container,
            mcp_client_factory=CountingMcpClientFactory(clients),
        )

        with pytest.raises(AgentCompilationError) as failure:
            async with host:
                pass

        issues = failure.value.issues
        assert [issue.code for issue in issues] == [AgentErrorCode.ON_OUTPUT_INVOKER_MISSING]
        assert _AGENT in issues[0].message
        assert lifecycle_log == []

    async def test_starts_normally_when_there_is_no_hook(
        self,
        identity: Identity,
        deps: StubDepsFactory,
        container: LoomContainer,
    ) -> None:
        """The dict bundle stays valid for a deployment without hooks."""
        engine = ScriptedEngine()
        host = AgentHost(
            plans=[scripted_plan(_AGENT)],
            config=make_ai_config(),
            engine_plugin=CountingEngineProvider(engines={_AGENT: engine}),
            deps=deps,
            container=container,
        )

        async with host:
            result = await host.run(_AGENT, "prompt", identity=identity)

        assert result.interaction_id is not None
