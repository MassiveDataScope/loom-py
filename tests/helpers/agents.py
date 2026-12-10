"""Fakes and builders shared by the agent runtime tests.

Nothing here touches the network, a credential or a token: every live client
is a local stub and every engine replays a fixed script.  The module imports
no symbol from ``loom.ai.execution`` or ``loom.http.fastapi.agents``, so a
broken runtime module fails the tests that import it, not every test that
needs a fake.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, ClassVar, Protocol

import msgspec
import pydantic
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart, ToolReturnPart
from pydantic_ai.models import Model
from pydantic_ai.models.function import AgentInfo, DeltaToolCall, DeltaToolCalls, FunctionModel

from loom.ai.abc import (
    AgentHandle,
    Conversation,
    McpSession,
    McpToolCallResult,
    McpToolInfo,
    Prompt,
    StateShape,
)
from loom.ai.compiler import (
    AgentPlan,
    CompiledA2ACapability,
    CompiledCapability,
    CompiledConversation,
    CompiledInstruction,
    CompiledMcpCapability,
    CompiledOutput,
    CompiledOutputHook,
)
from loom.ai.config import AgentEndpointConfig, McpServerConfig
from loom.ai.declarative import PolicySpec
from loom.ai.inference import InferenceTarget
from loom.composition._ai import AgentDepsFactory
from loom.core.command import Command
from loom.core.di import LoomContainer
from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.model import loom_type, msgspec_type
from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.use_case import Agent, Caller, Input, UseCase
from loom.core.use_case.factory import UseCaseFactory
from loom.core.use_case.invoker import AppInvoker, ApplicationInvoker
from loom.core.use_case.keys import use_case_key
from loom.core.use_case.registry import UseCaseRegistry
from loom.testing import make
from tests.helpers.ai import (
    ScriptedEngine,
)


class RecordingMcpSession:
    """MCP session double that records every call it serves.

    Args:
        label: Name used in the shared lifecycle log.
        tools: Tool names the server claims to expose.
        schemas: Names, among ``tools``, that publish an output schema; the
            rest report none (T301).
        results: Structured content returned per tool name; missing names
            return ``None``. A name mapped to :data:`FAILED` reports the
            server's own error flag instead (T302).
        list_delay_ms: Time one ``list_tools`` round trip costs, so a test can
            express a start-up budget spent on listing rather than connecting.
        call_delay_ms: Time one ``call_tool`` round trip costs before the server answers.
    """

    def __init__(
        self,
        *,
        label: str = "stub",
        tools: Sequence[str] = ("alpha", "beta"),
        schemas: Sequence[str] = (),
        results: Mapping[str, object] | None = None,
        list_delay_ms: int = 0,
        call_delay_ms: int = 0,
    ) -> None:
        self.label = label
        self.tools = tuple(tools)
        self.schemas = frozenset(schemas)
        self.results = dict(results or {})
        self.list_delay_ms = list_delay_ms
        self.call_delay_ms = call_delay_ms
        self.calls: list[tuple[str, Mapping[str, Any]]] = []
        self.listed = 0

    async def list_tools(self) -> tuple[McpToolInfo, ...]:
        """Return the tools the stub server exposes, each with its schema flag."""
        self.listed += 1
        if self.list_delay_ms:
            await asyncio.sleep(self.list_delay_ms / 1000)
        return tuple(
            McpToolInfo(name=name, has_output_schema=name in self.schemas) for name in self.tools
        )

    async def call_tool(self, name: str, arguments: Mapping[str, Any]) -> McpToolCallResult:
        """Record the invocation and return the scripted protocol-level result."""
        if self.call_delay_ms:
            await asyncio.sleep(self.call_delay_ms / 1000)
        self.calls.append((name, dict(arguments)))
        outcome = self.results.get(name)
        if outcome is FAILED:
            return McpToolCallResult(ok=False, structured=None)
        return McpToolCallResult(ok=True, structured=outcome)


FAILED = object()
"""Sentinel: :attr:`RecordingMcpSession.results` maps a tool name to this to
script an ``is_error`` result instead of a structured one (T302)."""


class InterleavingSensitiveSession:
    """Session that returns the wrong answer if two calls ever interleave.

    Each call writes its token into a single shared slot, awaits a real
    suspension point and reads the slot back.  Serialised access returns each
    caller its own token; interleaved access returns the last writer's token
    to everybody, which is exactly the poisoned-session failure T078 guards.

    Args:
        delay_ms: Suspension inside the critical section, in milliseconds.
    """

    def __init__(self, *, delay_ms: int = 10) -> None:
        self._delay_s = delay_ms / 1000
        self._slot: str = ""
        self._busy = False
        self.interleaved = False
        self.started: list[str] = []
        self.completed: list[str] = []

    async def list_tools(self) -> tuple[McpToolInfo, ...]:
        """Return a fixed tool name; the poisoning test never filters."""
        return (McpToolInfo(name="echo", has_output_schema=False),)

    async def call_tool(self, name: str, arguments: Mapping[str, Any]) -> McpToolCallResult:
        """Echo ``arguments['token']`` back, unless two calls overlapped."""
        del name
        token = str(arguments["token"])
        if self._busy:
            self.interleaved = True
        self._busy = True
        self.started.append(token)
        self._slot = token
        try:
            await asyncio.sleep(self._delay_s)
            self.completed.append(token)
            return McpToolCallResult(ok=True, structured=self._slot)
        finally:
            self._busy = False


class StubMcpClient:
    """Async context manager standing in for one live MCP client.

    Args:
        label: Name recorded in ``log`` on open and on close.
        session: Session handed to the host once connected.
        log: Shared lifecycle log receiving ``open:<label>``/``close:<label>``.
        connect_delay_ms: Delay before the connection is considered open.
        never_connects: When true the connection never completes, standing in
            for an unreachable server.
    """

    def __init__(
        self,
        *,
        label: str,
        session: McpSession,
        log: list[str],
        connect_delay_ms: int = 0,
        never_connects: bool = False,
    ) -> None:
        self.label = label
        self.session = session
        self.log = log
        self.connect_delay_ms = connect_delay_ms
        self.never_connects = never_connects

    @classmethod
    def hanging(cls, label: str, log: list[str]) -> StubMcpClient:
        """Return a client whose connection never completes, as an unreachable server's."""
        return cls(label=label, session=RecordingMcpSession(), log=log, never_connects=True)

    async def __aenter__(self) -> McpSession:
        """Connect the stub and record the open in the shared log."""
        if self.never_connects:
            await asyncio.Event().wait()
        if self.connect_delay_ms:
            await asyncio.sleep(self.connect_delay_ms / 1000)
        self.log.append(f"open:{self.label}")
        return self.session

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Record the close in the shared log."""
        self.log.append(f"close:{self.label}")


@dataclass(frozen=True, slots=True)
class RefusingMcpClient:
    """MCP client double whose connection is refused: a server that rejects it.

    Args:
        reason: Text of the :class:`ConnectionError` the connection fails with.
    """

    reason: str = "refused"

    async def __aenter__(self) -> McpSession:
        """Fail the connection with :attr:`reason`."""
        raise ConnectionError(self.reason)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Nothing to close: the connection never opened."""


StubClients = Mapping[str, AbstractAsyncContextManager[McpSession]]
"""Stub client per server or remote agent name, as a client factory resolves them."""


@dataclass(frozen=True, slots=True)
class StubA2AClientFactory:
    """``A2AClientFactory`` returning the stub client registered under the remote agent's name.

    Args:
        clients: Stub client per remote agent name.
    """

    clients: StubClients

    def __call__(
        self, capability: CompiledA2ACapability
    ) -> AbstractAsyncContextManager[McpSession]:
        """Return the stub client registered for the capability's agent."""
        return self.clients[capability.agent]


@dataclass
class CountingMcpClientFactory:
    """``McpClientFactory`` recording each call it serves, by server name.

    A shared open/close log (``lifecycle_log``) proves a client opened once;
    it does not prove the *factory callable* itself was invoked only once,
    which is the number the plan's "to be measured, not assumed" note (S6)
    and T501/AC2 call for: a real call counter on the factory, not a reading
    of the log an unrelated refactor could leave stale.

    Args:
        clients: Stub client per registered server name.

    Attributes:
        calls: Server name of every invocation, in order.
    """

    clients: Mapping[str, AbstractAsyncContextManager[McpSession]]
    calls: list[str] = field(default_factory=list)

    def __call__(
        self, capability: CompiledMcpCapability
    ) -> AbstractAsyncContextManager[McpSession]:
        """Record the call and return the stub client registered for it."""
        self.calls.append(capability.server)
        return self.clients[capability.server]


class FakeUow:
    """Unit of work recording its transaction calls into a shared log.

    Args:
        log: Shared sequence receiving ``begin``/``commit``/``rollback``.
    """

    is_transactional: ClassVar[bool] = True

    def __init__(self, log: list[str]) -> None:
        self._log = log

    async def begin(self) -> None:
        """Record the start of the transaction."""
        self._log.append("begin")

    async def commit(self) -> None:
        """Record the commit."""
        self._log.append("commit")

    async def rollback(self) -> None:
        """Record the rollback."""
        self._log.append("rollback")

    async def __aenter__(self) -> FakeUow:
        """Begin on entry, as the protocol prescribes."""
        await self.begin()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Commit on a clean exit, roll back otherwise."""
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()


class FakeUowFactory:
    """Unit-of-work factory whose every unit records into one shared log.

    Attributes:
        log: Transaction calls in the order the executor issued them.
    """

    def __init__(self) -> None:
        self.log: list[str] = []

    def create(self) -> FakeUow:
        """Return a fresh recording unit of work."""
        return FakeUow(self.log)


@dataclass
class RecordingDepsFactory:
    """Deps factory running real use cases through a real executor, no database.

    Built the way the composition root builds it: the use cases are compiled
    by a :class:`UseCaseCompiler`, executed by a :class:`UseCaseExecutor` over
    a recording unit of work, resolved through a :class:`UseCaseRegistry`, and
    each bundle is the composition root's :class:`AgentDepsFactory` bundle.

    Args:
        use_cases: Use-case types to compile and register.

    Attributes:
        uow: The recording unit-of-work factory, for transaction assertions.
    """

    use_cases: Sequence[type[Compilable]]
    uow: FakeUowFactory = field(default_factory=FakeUowFactory)

    def __post_init__(self) -> None:
        compiler = UseCaseCompiler()
        for use_case in self.use_cases:
            compiler.compile(use_case)
        self._registry = UseCaseRegistry.build(list(self.use_cases))
        self._executor = UseCaseExecutor(
            compiler, coordinator=OrderedCommits({DEFAULT_STORE: self.uow})
        )

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the composition root's bundle for one invocation over *container*."""
        return AgentDepsFactory(self.invoker(container)).build(identity, container, state)

    def invoker(self, container: LoomContainer) -> AppInvoker:
        """Return the application's invoker over *container*."""
        return AppInvoker(UseCaseFactory(container), self._executor, self._registry)

    def registered_in(self, container: LoomContainer) -> RecordingDepsFactory:
        """Register the application's invoker in *container*, as the kernel does; return self."""
        container.register_instance(ApplicationInvoker, self.invoker(container))
        return self


AGENT = "analyst"
"""Name of the agent a plan is compiled for unless a test names another."""

TEST_POLICIES = make(
    PolicySpec, retries=0, tool_timeout_ms=1000, max_iterations=8, run_timeout_ms=5000
)
"""Test-sized limits: no retry and short timeouts, so a failing run fails fast."""

UNHURRIED_POLICIES = make(PolicySpec, retries=0, tool_timeout_ms=60_000)
"""Limits that never cut a hook or a loader: a test whose claim is not a timeout
stays green on a host whose event loop stalls for a second."""

ACTIVE_ENDPOINT = make(AgentEndpointConfig, enabled=True, auth="external")
"""An HTTP stanza in force, verified by the deployment's own authenticator."""

OPEN_STATE_SHAPE = StateShape(schema=None, loom_type=None)
"""The ``deps_type: dict`` waiver shape: no schema, no boundary type."""


class DefaultedState(msgspec.Struct, forbid_unknown_fields=True):
    """A declared state with one required field and one declared default."""

    brand: str
    km: int = 0


class DefaultedStateModel(pydantic.BaseModel):
    """Pydantic twin of :class:`DefaultedState`, same fields, same default."""

    model_config = pydantic.ConfigDict(extra="forbid")

    brand: str
    km: int = 0


SCHEMA_STATE_SHAPE = make(
    StateShape, schema={"type": "object"}, loom_type=msgspec_type(DefaultedState)
)
"""The declared shape of :class:`DefaultedState`."""

PYDANTIC_STATE_SHAPE = make(
    StateShape, schema={"type": "object"}, loom_type=loom_type(DefaultedStateModel)
)
"""The declared shape of :class:`DefaultedStateModel`."""


def scripted_plan(
    name: str = AGENT,
    *,
    capabilities: Sequence[CompiledCapability] = (),
    policies: PolicySpec | None = None,
    state: StateShape | None = None,
) -> AgentPlan:
    """Build a compiled plan with a decodable output and no secret material."""
    return AgentPlan(
        name=name,
        description=f"{name} test agent",
        instructions=(CompiledInstruction(text="answer"),),
        state=state,
        spec_version=1,
        inference=InferenceTarget(provider="fake", model="fake-model"),
        output=CompiledOutput(
            schema={"type": "object"},
            loom_type=msgspec_type(dict),
        ),
        capabilities=tuple(capabilities),
        policies=policies if policies is not None else TEST_POLICIES,
        metadata={},
    )


class AppraisalStruct(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Msgspec twin of :class:`AppraisalModel`, same shape, same builtins."""

    issuer: str
    total: float


class AppraisalModel(pydantic.BaseModel):
    """Strict pydantic twin of :class:`AppraisalStruct`, same shape, same builtins."""

    model_config = pydantic.ConfigDict(extra="forbid")

    issuer: str
    total: float


OUTPUT_TWINS: tuple[tuple[str, type[Any], object], ...] = (
    ("msgspec", AppraisalStruct, AppraisalStruct(issuer="Acme", total=42.5)),
    ("pydantic", AppraisalModel, AppraisalModel(issuer="Acme", total=42.5)),
)
"""One boundary type per library, the answer built from it, and its id."""


def plan_with_output(cls: type[Any], *, name: str = AGENT) -> AgentPlan:
    """A plan whose declared output is ``cls``, compiled through ``loom_type``."""
    return msgspec.structs.replace(
        scripted_plan(name),
        output=CompiledOutput(schema={"type": "object"}, loom_type=loom_type(cls)),
    )


MCP_URL = "https://{server}.internal/mcp"
"""The address ``ai.mcp_servers.<server>`` resolves to, so a grant and its server agree."""

DEFAULT_MCP_SERVER = "tools"
"""Name a plain MCP grant refers to; the deployment maps it to an address."""


def make_mcp_capability(
    server: str = DEFAULT_MCP_SERVER,
    *,
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
) -> CompiledMcpCapability:
    """Build an MCP capability naming a registered server and its glob filter."""
    return make(
        CompiledMcpCapability,
        server=server,
        url=MCP_URL.format(server=server),
        include=tuple(include),
        exclude=tuple(exclude),
    )


def make_mcp_servers(*servers: str) -> dict[str, McpServerConfig]:
    """Build the ``ai.mcp_servers`` entries the named grants resolve against."""
    return {
        server: make(McpServerConfig, url=Dsn(MCP_URL.format(server=server))) for server in servers
    }


CANARY = "canary-9d41-order-payload"
"""Marker the served payload carries; no stream event may ever contain it."""

STDIO_SERVER_NAME = "orders"
"""Name the stdio MCP server test child is registered under."""

STDIO_AGENT = "order-clerk"
"""Agent the stdio MCP tests compile over the stdio server."""


@dataclass(frozen=True)
class CapabilityDeps:
    """Bundle satisfying the capability boundary: a verified caller and a container."""

    identity: Identity
    container: LoomContainer


class CapabilityDepsFactory:
    """Per-invocation factory producing a well-formed :class:`CapabilityDeps`."""

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the bundle every MCP tool call is guarded against."""
        return CapabilityDeps(identity=identity, container=container)


class ScriptedToolModel:
    """A model that issues a fixed tool call, then answers.

    It records the tool surface the engine offered it, which is how a test
    observes what the grant's filter actually let through.

    Args:
        calls: ``(tool name, arguments)`` pairs to issue, in order.
    """

    def __init__(self, *, calls: Sequence[tuple[str, Mapping[str, Any]]] = ()) -> None:
        self.calls = tuple(calls)
        self.offered_tools: tuple[str, ...] = ()
        self.tool_returns: list[str] = []
        self._answer = msgspec.json.encode({"answer": "done"}).decode()
        self._step = 0
        self._seen: set[str] = set()

    def as_model(self) -> Model:
        """Return the ``FunctionModel`` the engine will drive.

        Both modes are scripted: the host always drives the engine through
        ``run_stream``, so a response-only ``FunctionModel`` would fail the run
        before the MCP toolset was ever consulted.
        """
        return FunctionModel(self._respond, stream_function=self._stream)

    def _respond(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self.offered_tools = tuple(tool.name for tool in info.function_tools)
        self._collect(messages)
        if self._step < len(self.calls):
            name, arguments = self.calls[self._step]
            self._step += 1
            return ModelResponse(
                parts=[
                    ToolCallPart(
                        tool_name=name, args=dict(arguments), tool_call_id=f"call-{self._step}"
                    )
                ]
            )
        return ModelResponse(
            parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=self._answer)]
        )

    async def _stream(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> AsyncIterator[DeltaToolCalls]:
        self.offered_tools = tuple(tool.name for tool in info.function_tools)
        self._collect(messages)
        if self._step < len(self.calls):
            name, arguments = self.calls[self._step]
            self._step += 1
            yield {
                0: DeltaToolCall(
                    name=name,
                    json_args=msgspec.json.encode(dict(arguments)).decode(),
                    tool_call_id=f"call-{self._step}",
                )
            }
            return
        yield {
            0: DeltaToolCall(
                name=info.output_tools[0].name, json_args=self._answer, tool_call_id="final"
            )
        }

    def _collect(self, messages: Sequence[ModelMessage]) -> None:
        for message in messages:
            for part in getattr(message, "parts", ()):
                if isinstance(part, ToolReturnPart) and part.tool_call_id not in self._seen:
                    self._seen.add(part.tool_call_id)
                    self.tool_returns.append(str(part.content))


class TurnRecorded(msgspec.Struct, frozen=True):
    """Result of recording one turn: what ``hook_result`` carries to the client."""

    triage_id: str


class TurnCommand(Command, frozen=True, kw_only=True):
    """What the hook wants from a run: the output, the id, the thread."""

    output: dict[str, Any]
    interaction_id: str
    conversation_id: str | None = None


class HistoryCommand(Command, frozen=True, kw_only=True):
    """What the loader wants from a run: the thread to continue."""

    conversation_id: str


@dataclass
class ConversationRecorder:
    """Shared observer of the hook and loader executions, resolved from the container.

    Attributes:
        commands: One entry per hook execution, in order.
        timeline: ``"hook"`` appended when a hook runs; tests append frames.
        entered: Set when the first hook execution starts.
        gate: When set, a hook execution waits on it before completing.
        failure: Exception a hook execution raises instead of completing.
        load_commands: One entry per loader execution, in order.
        load_callers: The caller of each loader execution, in order.
        load_failure: Exception a loader execution raises instead of returning.
        history: What the loader returns; ``None`` makes every turn a first one.
    """

    commands: list[TurnCommand] = field(default_factory=list)
    timeline: list[str] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    gate: asyncio.Event | None = None
    failure: Exception | None = None
    load_commands: list[HistoryCommand] = field(default_factory=list)
    load_callers: list[Identity] = field(default_factory=list)
    load_failure: Exception | None = None
    history: bytes | None = None

    async def record(self, command: TurnCommand) -> None:
        """Record one hook execution, honouring the gate and raising the failure if any."""
        self.commands.append(command)
        self.timeline.append("hook")
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.failure is not None:
            raise self.failure

    async def load(self, command: HistoryCommand, caller: Identity) -> bytes | None:
        """Record one loader execution and return the scripted history."""
        self.load_commands.append(command)
        self.load_callers.append(caller)
        if self.load_failure is not None:
            raise self.load_failure
        return self.history


@use_case_key("conversations.record_turn_over_the_wire")
class RecordTurn(UseCase[Any, TurnRecorded]):
    """Records a turn once the agent has produced it."""

    def __init__(self, recorder: ConversationRecorder) -> None:
        self._recorder = recorder

    async def execute(
        self, cmd: TurnCommand = Input(), caller: Identity = Caller()
    ) -> TurnRecorded:
        del caller
        await self._recorder.record(cmd)
        return TurnRecorded(triage_id=cmd.interaction_id)


@use_case_key("conversations.load_over_the_wire")
class LoadHistory(UseCase[Any, bytes | None]):
    """Returns the prior history of a conversation."""

    def __init__(self, recorder: ConversationRecorder) -> None:
        self._recorder = recorder

    async def execute(
        self, cmd: HistoryCommand = Input(), caller: Identity = Caller()
    ) -> bytes | None:
        return await self._recorder.load(cmd, caller)


def conversational_plan(
    name: str, *, hook: bool = True, loader: bool = False, policies: PolicySpec = TEST_POLICIES
) -> AgentPlan:
    """Build a plan whose ``on_output`` and ``conversation`` name the shared doubles.

    Args:
        name: Agent name of the plan.
        hook: Whether ``on_output`` names :class:`RecordTurn`.
        loader: Whether ``conversation`` names :class:`LoadHistory`.
        policies: The plan's limits; the hook and the loader are bounded by
            ``tool_timeout_ms``.
    """
    plan = scripted_plan(name, policies=policies)
    if hook:
        on_output = CompiledOutputHook(
            usecase="conversations.record_turn_over_the_wire",
            use_case=RecordTurn,
            accepted=frozenset(info.name for info in msgspec.structs.fields(TurnCommand)),
        )
        plan = msgspec.structs.replace(plan, on_output=on_output)
    if loader:
        conversation = CompiledConversation(
            usecase="conversations.load_over_the_wire",
            use_case=LoadHistory,
            accepted=frozenset(info.name for info in msgspec.structs.fields(HistoryCommand)),
        )
        plan = msgspec.structs.replace(plan, conversation=conversation)
    return plan


class RecordingScriptedEngine(ScriptedEngine):
    """A :class:`ScriptedEngine` that also records the identity and state of every run.

    What a marker-driven run must prove is not merely that it returns an
    answer, but that the identity reaching the model is the one the executor
    bound the handle to — never a worker identity, never a value read back
    out of the caller-facing parameters. Recording it here, at the one seam
    between the handle and the "model", is what lets a test assert on it.
    ``states`` is the corresponding record for T303's own channel: what the
    host resolved *this* run's ``state`` to, after FR-010's check and
    FR-009's defaults.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.identities: list[Identity] = []
        self.states: list[object | None] = []

    def run_stream(
        self,
        prompt: Prompt,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        state: object | None = None,
    ) -> Any:
        self.identities.append(identity)
        self.states.append(state)
        return super().run_stream(prompt, identity=identity, conversation=conversation, state=state)


class ShapedRecordingEngine(RecordingScriptedEngine):
    """A :class:`RecordingScriptedEngine` that also serves per-run shape overrides.

    Records ``output_type`` per call to ``run_stream_shaped`` so a test can
    tell an ``AgentHandle.run(expect=...)``/``run_text`` call apart from a
    plain ``run(prompt)`` — the latter goes through ``run_stream`` alone,
    never through this method (T304).
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.shaped_calls: list[type[Any]] = []

    def run_stream_shaped(
        self,
        prompt: Prompt,
        *,
        identity: Identity,
        conversation: Conversation | None = None,
        output_type: type[Any],
        state: object | None = None,
    ) -> Any:
        self.shaped_calls.append(output_type)
        return self.run_stream(prompt, identity=identity, conversation=conversation, state=state)


MARKER_AGENT_NAME = "triage"
"""Agent name every marker use case below reaches through ``Agent()``."""


class MarkerAgentUseCase(UseCase[object, dict[str, object]]):
    """The example the spec's marker shape describes, at its simplest.

    Declares both ``Caller()`` and ``Agent()``: the handle must close over
    the same identity ``caller`` receives, both bound by the executor from
    the one identity the transport verified for this execution.
    """

    async def execute(
        self,
        caller: Identity = Caller(),
        triage: AgentHandle[dict[str, Any]] = Agent(MARKER_AGENT_NAME),
    ) -> dict[str, object]:
        answer = await triage.run("assess this")
        return {"caller_subject": caller.subject, "output": answer.output}


class ShadowedIdentityParamUseCase(UseCase[object, dict[str, object]]):
    """A primitive parameter that merely *looks* like an identity.

    Regression fixture for the exact defect a reviewer found in the SQL pull
    request: a value the caller controls through ``params`` must never reach
    the model as if it were the verified identity. ``identity`` here is a
    plain ``str`` — an ordinary primitive parameter with no marker — so a
    caller may set it to anything; the handle must still run as ``caller``,
    read only from the ``Caller()``/``Agent()`` bindings.
    """

    async def execute(
        self,
        identity: str,
        caller: Identity = Caller(),
        triage: AgentHandle[dict[str, Any]] = Agent(MARKER_AGENT_NAME),
    ) -> dict[str, object]:
        answer = await triage.run(identity)
        return {
            "param_identity": identity,
            "caller_subject": caller.subject,
            "output": answer.output,
        }


OUTER_MARKER_AGENT_NAME = "outer"
INNER_MARKER_AGENT_NAME = "inner"


class OuterMarkerUseCase(UseCase[object, dict[str, object]]):
    """Declares the outer agent of a nested-call scenario."""

    async def execute(
        self,
        caller: Identity = Caller(),
        outer: AgentHandle[dict[str, Any]] = Agent(OUTER_MARKER_AGENT_NAME),
    ) -> dict[str, object]:
        del caller
        answer = await outer.run("go")
        return {"output": answer.output}


class InnerMarkerUseCase(UseCase[object, dict[str, object]]):
    """Declares the inner agent a nested call reaches from inside the outer run.

    Stands in for an output hook or a tool's own use case invoking another
    agent — the exact shape spec 011's rewritten paragraph (T601) describes.
    """

    async def execute(
        self,
        caller: Identity = Caller(),
        inner: AgentHandle[dict[str, Any]] = Agent(INNER_MARKER_AGENT_NAME),
    ) -> dict[str, object]:
        del caller
        answer = await inner.run("go deeper")
        return {"output": answer.output}


class MarkerExecutor(Protocol):
    """Compiles use cases and builds the real executor a marker test drives."""

    def __call__(self, *use_cases: type[Compilable]) -> tuple[UseCaseCompiler, UseCaseExecutor]:
        """Compile *use_cases*, nested ones included, and return the compiler and executor.

        The executor is bound to no agent resolver: the test binds one once its
        own ``AgentHost`` exists.
        """
        ...
