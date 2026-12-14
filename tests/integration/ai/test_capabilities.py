"""Governed capabilities (US5): containment, identity and fail-closed SQL roles.

Every test drives the **real** pydantic-ai adapter over a scripted
``FunctionModel``: no network, no credential, no provider key. The model is the
only double on the engine side; the application side (the invoker, the SQL
service) is a recorder registered in a real :class:`~loom.core.di.LoomContainer`,
so an assertion about "what the capability actually did" is an assertion about
the call that reached the application, never about prose.

Covers T119 (containment, FR-042/SC-010), T120 (identity, FR-043/FR-045),
T123 (no path to the shared ``default_role``, FR-043a), the result bounds of
FR-046b, and the capability kinds the adapter announces.
"""

from __future__ import annotations

import importlib.util
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgspec
import pytest
from pydantic_ai import ToolReturn
from pydantic_ai.exceptions import (
    ApprovalRequired,
    CallDeferred,
    ModelHTTPError,
    ModelRetry,
)
from pydantic_ai.messages import (
    FunctionToolResultEvent,
    ModelMessage,
    ModelResponse,
    RetryPromptPart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models import Model
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.tools import Tool
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset

from loom.ai.abc import AgentEngine, ToolResultEvent, ToolsetContext
from loom.ai.compiler import (
    CompiledMcpCapability,
    CompiledNativeCapability,
    CompiledPythonCapability,
    CompiledSkillsCapability,
    CompiledSqlCapability,
    CompiledUsecaseCapability,
)
from loom.ai.declarative import PolicySpec
from loom.ai.engines.pydantic_ai import PydanticAIEnginePlugin, _capabilities
from loom.ai.engines.pydantic_ai._a2a import RemoteSender, send_to_remote_agent
from loom.ai.engines.pydantic_ai._events import translate
from loom.ai.engines.pydantic_ai._mcp import SharedMcpToolsets
from loom.ai.errors import (
    AgentCompilationError,
    AgentErrorCode,
    AgentRunErrorClass,
    AgentRunErrorCode,
)
from loom.ai.execution import AgentHost, AgentRunError
from loom.composition._ai import AgentDepsFactory
from loom.core.bootstrap import create_kernel
from loom.core.command import Command
from loom.core.di import LoomContainer
from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.errors import Forbidden
from loom.core.execution import ExecutionScope
from loom.core.identity import ANONYMOUS, Identity, current_identity
from loom.core.model.redaction import Dsn
from loom.core.stores.sql.abc import SqlColumn, SqlQueryResult
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.core.use_case import Caller
from loom.core.use_case.invoker import ApplicationInvoker, EntityInvoker
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from tests.helpers.agents import TEST_POLICIES, scripted_plan
from tests.helpers.ai import CountingEngineProvider, StubDepsFactory, make_ai_config

_HARNESS_MISSING = pytest.mark.skipif(
    importlib.util.find_spec("pydantic_ai_harness") is None,
    reason="pydantic-ai-harness pins its own pydantic-ai release; the floor job runs without it",
)

CANARY = "SECRET-CANARY-9931"
"""Token planted in every row payload; it must never reach the model."""

CONNECTION = "reporting"
ALLOWED_ROLE = "role_reporting_reader"
SHARED_DEFAULT_ROLE = "role_shared_default"
UNRELATED_ROLE = "role_unrelated"

ANALYST = Identity(subject="user-1", roles=(ALLOWED_ROLE,), mechanism="test")
"""Authenticated caller holding exactly one allowlisted role."""

ROLELESS = Identity(subject="user-2", roles=(UNRELATED_ROLE,), mechanism="test")
"""Authenticated caller holding no allowlisted role."""


# ---------------------------------------------------------------------------
# Granted and ungranted operations
# ---------------------------------------------------------------------------


class CreateProductUseCase(UseCase[object, str]):
    """Granted operation: creates a product."""

    async def execute(self, name: str) -> str:
        """Return a confirmation for ``name``."""
        return f"created {name}"


class GetProductUseCase(UseCase[object, str]):
    """Granted operation: reads one product."""

    async def execute(self, product_id: str) -> str:
        """Return a description of ``product_id``."""
        return f"product {product_id}"


class DeleteProductUseCase(UseCase[object, str]):
    """Registered in the application but **not** granted to the agent."""

    async def execute(self, product_id: str) -> str:
        """Delete ``product_id``; the agent must never reach this."""
        return f"deleted {product_id}"


class WhoAmIUseCase(UseCase[object, str]):
    """Granted operation that declares the caller, as FR-043 requires."""

    async def execute(self, caller: Identity = Caller()) -> str:
        """Return the subject of the verified caller of this invocation."""
        return caller.subject


class RenameProduct(Command, frozen=True):
    """The command a rename carries as its payload."""

    name: str


class RenameProductUseCase(UseCase[object, str]):
    """Granted operation taking a parameter and a command payload."""

    async def execute(self, product_id: str, cmd: RenameProduct = Input()) -> str:
        """Return a confirmation for the rename."""
        return f"renamed {product_id} to {cmd.name}"


def _compile_use_cases() -> None:
    compiler = UseCaseCompiler()
    for use_case in (
        CreateProductUseCase,
        GetProductUseCase,
        DeleteProductUseCase,
        WhoAmIUseCase,
        RenameProductUseCase,
    ):
        compiler.compile(use_case)


_compile_use_cases()

GRANTED_TOOLS = ("usecase_product_create", "usecase_product_get")
"""Tool names the two granted keys derive (design D2: ``product:create`` →
``usecase_product_create``)."""

UNGRANTED_TOOL = "usecase_product_delete"
"""Name the ungranted key *would* derive; no tool may carry it."""

SQL_TOOL = f"sql_{CONNECTION}"
"""Name of the single tool a ``sql`` capability publishes (design D3)."""


def usecase_capability() -> CompiledUsecaseCapability:
    """Grant exactly two of the three registered operations."""
    return CompiledUsecaseCapability(
        keys=("product:create", "product:get"),
        use_cases=(CreateProductUseCase, GetProductUseCase),
    )


def bound_connection(*, max_sql_bytes: int = 262144) -> SqlConnectionConfig:
    """A read-only connection that *does* carry a shared ``default_role``.

    The shared role is set on purpose: it is the exact regression FR-043a
    forbids. Without it, a capability reaching ``execute(roles=())`` would
    succeed silently and the role tests would not bite.
    """
    return SqlConnectionConfig(
        backend="clickhouse",
        url=Dsn("clickhouse://reports.internal:8123/reporting"),
        allowed_roles=(ALLOWED_ROLE,),
        default_role=SHARED_DEFAULT_ROLE,
        readonly=True,
        max_sql_bytes=max_sql_bytes,
    )


def sql_capability(
    *,
    max_rows: int = 1000,
    max_result_bytes: int = 1_000_000,
    max_sql_bytes: int = 262144,
    connection: str = CONNECTION,
) -> CompiledSqlCapability:
    """Grant the bound connection under explicit bounds (FR-046b)."""
    return CompiledSqlCapability(
        connection=connection,
        config=bound_connection(max_sql_bytes=max_sql_bytes),
        max_rows=max_rows,
        max_result_bytes=max_result_bytes,
    )


# ---------------------------------------------------------------------------
# Application-side recorders
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RecordedInvocation:
    """One use-case invocation as the application observed it.

    Attributes:
        use_case: Type the capability asked the invoker to run.
        params: Primitive parameters handed over.
        payload: Command payload handed over, if any.
        identity: The identity acting when the invoker was called, the one
            the real ``AppInvoker``'s executor acts as.
    """

    use_case: type[Compilable]
    params: Mapping[str, Any]
    payload: Mapping[str, Any] | None
    identity: Identity | None


class RecordingInvoker:
    """``ApplicationInvoker`` double recording every invocation and its caller.

    Args:
        result: Value every invocation returns.
        failure: Raised *after* the invocation is recorded, so a test can tell
            an operation that already happened from one that never ran.
    """

    def __init__(self, result: str = "done", *, failure: Exception | None = None) -> None:
        self.result = result
        self.failure = failure
        self.calls: list[RecordedInvocation] = []

    async def invoke(
        self,
        use_case: type[Compilable],
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> str:
        """Record the call and the identity acting, and return the fixed result."""
        self.calls.append(
            RecordedInvocation(
                use_case=use_case,
                params=dict(params or {}),
                payload=dict(payload) if payload is not None else None,
                identity=current_identity(),
            )
        )
        if self.failure is not None:
            raise self.failure
        return self.result

    async def invoke_name(
        self,
        key: str,
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> str:
        """Not used: the capability holds resolved types, never keys."""
        raise AssertionError(f"the capability must not resolve '{key}' by name")

    def entity(self, model: type[Any]) -> EntityInvoker:
        """Not used by any capability."""
        raise AssertionError("the capability must not use the entity facade")


@dataclass(frozen=True)
class RecordedQuery:
    """One ``SqlQueryService.execute`` call as the service observed it.

    Attributes:
        sql: Statement the capability sent.
        connection: Connection name the capability named.
        roles: Roles the capability passed; ``None`` when it passed none.
        limit: Row limit the capability passed.
    """

    sql: str
    connection: str
    roles: tuple[str, ...] | None
    limit: int | None


def canary_result(rows: int) -> SqlQueryResult:
    """Build a result whose every row carries :data:`CANARY`."""
    return SqlQueryResult(
        columns=(SqlColumn(name="secret", type="String"),),
        rows=tuple((f"{CANARY}-{index}",) for index in range(rows)),
        row_count=rows,
        limit=rows,
        offset=0,
        has_more=False,
        elapsed_ms=1.0,
    )


class RecordingSqlQueryService(SqlQueryService):
    """``SqlQueryService`` double recording every ``execute`` call.

    It subclasses the real service so it resolves under the same container key
    the application registers, and it never touches an executor.

    Args:
        result: Result every call returns.
    """

    def __init__(self, result: SqlQueryResult) -> None:
        super().__init__(
            executors={}, config=SqlConfig(connections={CONNECTION: bound_connection()})
        )
        self.result = result
        self.calls: list[RecordedQuery] = []

    async def execute(
        self,
        sql: str,
        *,
        connection: str,
        roles: Sequence[str] | None = None,
        parameters: Mapping[str, Any] | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> SqlQueryResult:
        """Record the call — roles included, verbatim — and return the result."""
        del parameters, offset
        self.calls.append(
            RecordedQuery(
                sql=sql,
                connection=connection,
                roles=None if roles is None else tuple(roles),
                limit=limit,
            )
        )
        return self.result


# ---------------------------------------------------------------------------
# Engine-side scripting
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CapabilityDeps:
    """Dependency bundle satisfying the capability boundary contract (D1).

    Attributes:
        container: Application container the capability resolves from.
    """

    container: LoomContainer


class CapabilityDepsFactory:
    """Per-invocation factory producing a well-formed :class:`CapabilityDeps`."""

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the bundle carrying the container."""
        return CapabilityDeps(container=container)


@dataclass(frozen=True)
class InvokerBundle:
    """A deployment's own bundle carrying an invoker of its own beside the container.

    Attributes:
        container: Application container the capability resolves from.
        invoker: The deployment's invoker, for its own tools only.
    """

    container: LoomContainer
    invoker: RecordingInvoker


@dataclass(frozen=True)
class InvokerBundleFactory:
    """Per-invocation factory producing an :class:`InvokerBundle` around one invoker."""

    invoker: RecordingInvoker

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the bundle carrying the container and the deployment's invoker."""
        return InvokerBundle(container=container, invoker=self.invoker)


class ContainerlessDepsFactory:
    """Factory producing a bundle that exposes none of the contract's attributes.

    Models the deployment that wires a dependency bundle of its own: the
    capability boundary must fail closed.
    """

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return a bundle deliberately missing the contract's attributes."""
        del identity, container
        return object()


class ScriptedToolModel:
    """A model that issues a fixed sequence of tool calls, then answers.

    It records the tool surface it was offered and every tool return part it
    was handed, which is how a test observes containment, what a refusal
    actually shows the model, and which event the stream would carry.

    Args:
        calls: ``(tool name, arguments)`` pairs to issue, in order.
        answer: Structured answer emitted once the script is exhausted.
    """

    def __init__(
        self,
        *,
        calls: Sequence[tuple[str, Mapping[str, Any]]] = (),
        answer: Mapping[str, Any] | None = None,
    ) -> None:
        self.calls = tuple(calls)
        self.offered_tools: tuple[str, ...] = ()
        self.tool_returns: list[str] = []
        self.tool_parts: list[ToolReturnPart] = []
        self._answer = msgspec.json.encode(dict(answer or {"answer": "42"})).decode()
        self._step = 0
        self._seen: set[str] = set()

    def as_model(self) -> Model:
        """Return the ``FunctionModel`` the engine will drive."""
        return FunctionModel(self._respond)

    def _respond(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self.offered_tools = tuple(tool.name for tool in info.function_tools)
        self._collect(messages)
        if self._step < len(self.calls):
            name, arguments = self.calls[self._step]
            self._step += 1
            call_id = f"call-{self._step}"
            return ModelResponse(
                parts=[ToolCallPart(tool_name=name, args=dict(arguments), tool_call_id=call_id)]
            )
        return ModelResponse(
            parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=self._answer)]
        )

    def _collect(self, messages: Sequence[ModelMessage]) -> None:
        for message in messages:
            for part in getattr(message, "parts", ()):
                if isinstance(part, ToolReturnPart) and part.tool_call_id not in self._seen:
                    self._seen.add(part.tool_call_id)
                    self.tool_returns.append(str(part.content))
                    self.tool_parts.append(part)

    @property
    def shown(self) -> str:
        """Everything the model was ever shown as a tool result, concatenated."""
        return "\n".join(self.tool_returns)


def build_engine(
    *,
    capabilities: Sequence[Any],
    model: ScriptedToolModel,
    container: LoomContainer,
    deps: object,
    policies: PolicySpec = TEST_POLICIES,
    remote_sender: RemoteSender | None = None,
) -> AgentEngine:
    """Build the real adapter for a plan carrying ``capabilities``."""
    provider = PydanticAIEnginePlugin(
        model_resolver=lambda target: model.as_model(), remote_sender=remote_sender
    )
    plan = scripted_plan("analyst", capabilities=tuple(capabilities), policies=policies)
    return provider.create_engine(plan, deps=deps, container=container)  # type: ignore[arg-type]


@pytest.fixture
def invoker() -> RecordingInvoker:
    """Application invoker recording every use-case call and its caller."""
    return RecordingInvoker()


@pytest.fixture
def sql_service() -> RecordingSqlQueryService:
    """SQL service recording every ``execute`` call, roles included."""
    return RecordingSqlQueryService(canary_result(3))


@pytest.fixture
def app_container(
    invoker: RecordingInvoker, sql_service: RecordingSqlQueryService
) -> LoomContainer:
    """Container holding the recorders under the keys the application uses."""
    container = LoomContainer()
    container.register_instance(ApplicationInvoker, invoker)
    container.register_instance(SqlQueryService, sql_service)
    return container


# ---------------------------------------------------------------------------
# T119 — containment (FR-042, SC-010)
# ---------------------------------------------------------------------------


class TestContainment:
    async def test_only_the_granted_operations_are_offered_when_the_plan_declares_them(
        self, app_container: LoomContainer
    ) -> None:
        """Two granted keys publish two tools; the third key publishes none."""
        model = ScriptedToolModel()
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert sorted(model.offered_tools) == sorted(GRANTED_TOOLS)

    async def test_the_ungranted_operation_is_never_invoked_even_when_the_model_names_it(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """The ungranted key is unreachable even when the model names it.

        Naming a tool that was never published is model misbehaviour, not a
        capability refusal: pydantic-ai has no such tool to dispatch to, so the
        run ends in ``OUTPUT_SCHEMA_VIOLATION``.  What containment asserts is
        the other half — the ungranted operation is never invoked on any path.
        """
        model = ScriptedToolModel(calls=((UNGRANTED_TOOL, {"product_id": "p-1"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert failure.value.code is AgentRunErrorCode.OUTPUT_SCHEMA_VIOLATION
        assert invoker.calls == []


# ---------------------------------------------------------------------------
# T120 — identity (FR-043, FR-045)
# ---------------------------------------------------------------------------


class TestIdentity:
    async def test_the_capability_runs_under_the_callers_identity_when_invoked(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """The invocation observes the caller, never ``ANONYMOUS``."""
        model = ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert [call.identity for call in invoker.calls] == [ANALYST]

    async def test_no_operation_is_invoked_when_the_caller_is_anonymous(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """``usecase`` refuses an unauthenticated caller too (ruling R3).

        The compiler already rejects an anonymous-opt-out agent holding a
        ``usecase`` grant, so an ``ANONYMOUS`` identity arriving here means the
        transport failed to propagate a caller.  It fails closed instead of
        running the operation as nobody.
        """
        model = ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANONYMOUS):
            await engine.run("hello", identity=ANONYMOUS)

        assert failure.value.code is AgentRunErrorCode.UNAUTHORIZED
        assert invoker.calls == []

    async def test_a_bundle_exposing_no_container_is_refused_before_any_query(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """A bundle without a container fails closed where the tool reads it."""
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT 1"}),))
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=ContainerlessDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (failure.value.code, sql_service.calls) == (AgentRunErrorCode.UNAUTHORIZED, [])


class TestInvocation:
    async def test_the_parameters_and_the_payload_reach_the_invoker_as_the_identity_acting(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """What the model sends is what the use case receives, as the caller."""
        arguments = {"product_id": "p-1", "cmd": {"name": "widget"}}
        model = ScriptedToolModel(calls=(("usecase_product_rename", arguments),))
        engine = build_engine(
            capabilities=(
                CompiledUsecaseCapability(
                    keys=("product:rename",), use_cases=(RenameProductUseCase,)
                ),
            ),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert invoker.calls == [
            RecordedInvocation(
                use_case=RenameProductUseCase,
                params={"product_id": "p-1"},
                payload={"name": "widget"},
                identity=ANALYST,
            )
        ]

    async def test_runs_through_the_containers_invoker_not_the_bundles(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """A bundle's own invoker is never what a ``usecase`` tool invokes through."""
        bundle_invoker = RecordingInvoker()
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),)),
            container=app_container,
            deps=InvokerBundleFactory(bundle_invoker),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert ([call.identity for call in invoker.calls], bundle_invoker.calls) == ([ANALYST], [])

    def test_refuses_the_build_when_the_container_holds_no_invoker(self) -> None:
        """Without an invoker the engine is never built, naming the agent."""
        capabilities = (usecase_capability(),)
        model = ScriptedToolModel(calls=())
        container = LoomContainer()
        deps = CapabilityDepsFactory()

        with pytest.raises(AgentCompilationError) as failure:
            build_engine(capabilities=capabilities, model=model, container=container, deps=deps)

        assert [issue.code for issue in failure.value.issues] == [
            AgentErrorCode.USECASE_INVOKER_MISSING
        ]

    def test_refuses_the_build_when_the_container_holds_a_bound_invoker(self) -> None:
        kernel = create_kernel(config=object(), use_cases=[WhoAmIUseCase])
        kernel.container.register_instance(ApplicationInvoker, kernel.invoker.for_identity(ANALYST))
        capabilities = (usecase_capability(),)
        model = ScriptedToolModel(calls=())
        deps = CapabilityDepsFactory()

        with pytest.raises(AgentCompilationError) as failure:
            build_engine(
                capabilities=capabilities, model=model, container=kernel.container, deps=deps
            )

        assert [issue.code for issue in failure.value.issues] == [AgentErrorCode.INVOKER_BOUND]

    async def test_runs_through_the_invoker_the_container_held_when_the_engine_was_built(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """The invoker is resolved once, at build: one registered later is not used."""
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),)),
            container=app_container,
            deps=CapabilityDepsFactory(),
        )
        later = RecordingInvoker()
        app_container.register_instance(ApplicationInvoker, later)

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (len(invoker.calls), later.calls) == (1, [])


# ---------------------------------------------------------------------------
# T123 — no path reaches the shared ``default_role`` (FR-043a)
# ---------------------------------------------------------------------------


class TestSqlRolesAreBoundToTheCaller:
    async def test_the_query_arrives_with_the_resolved_roles_when_the_caller_is_authenticated(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """The roles reaching the service are the caller's resolved, non-empty tuple."""
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT 1"}),))
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert [call.roles for call in sql_service.calls] == [(ALLOWED_ROLE,)]

    async def test_no_query_arrives_with_empty_roles_even_when_the_agent_queries_twice(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """No recorded call carries ``None`` or ``()``: the shared default is unreachable."""
        model = ScriptedToolModel(
            calls=((SQL_TOOL, {"sql": "SELECT 1"}), (SQL_TOOL, {"sql": "SELECT 2"}))
        )
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        unbound = [call for call in sql_service.calls if not call.roles]
        assert (len(sql_service.calls), unbound) == (2, [])

    async def test_the_query_never_reaches_the_service_when_the_caller_is_anonymous(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """An anonymous caller is refused before ``execute`` is ever called."""
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT 1"}),))
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANONYMOUS):
            await engine.run("hello", identity=ANONYMOUS)

        assert (failure.value.code, sql_service.calls) == (AgentRunErrorCode.UNAUTHORIZED, [])

    async def test_the_query_never_reaches_the_service_when_the_caller_holds_no_allowed_role(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """A caller holding no allowlisted role never reaches the service."""
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT 1"}),))
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ROLELESS):
            await engine.run("hello", identity=ROLELESS)

        assert (failure.value.code, sql_service.calls) == (AgentRunErrorCode.UNAUTHORIZED, [])


# ---------------------------------------------------------------------------
# FR-046b — bounds enforced before the model's context
# ---------------------------------------------------------------------------


class TestResultBounds:
    async def test_the_model_sees_no_row_when_the_result_exceeds_max_rows(
        self, app_container: LoomContainer
    ) -> None:
        """A result above ``max_rows`` is refused, carrying no row data."""
        service = RecordingSqlQueryService(canary_result(5))
        app_container.register_instance(SqlQueryService, service)
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT secret FROM t"}),))
        engine = build_engine(
            capabilities=(sql_capability(max_rows=2),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (bool(model.tool_returns), CANARY in model.shown) == (True, False)

    async def test_the_model_sees_no_row_when_the_result_exceeds_max_result_bytes(
        self, app_container: LoomContainer
    ) -> None:
        """A result above ``max_result_bytes`` is refused, carrying no row data."""
        service = RecordingSqlQueryService(canary_result(3))
        app_container.register_instance(SqlQueryService, service)
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT secret FROM t"}),))
        engine = build_engine(
            capabilities=(sql_capability(max_rows=1000, max_result_bytes=16),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (bool(model.tool_returns), CANARY in model.shown) == (True, False)


# ---------------------------------------------------------------------------
# Design D10 — the kinds this phase honours
# ---------------------------------------------------------------------------


class TestSupportedCapabilityKinds:
    def test_the_supported_kinds_are_this_phases_when_the_provider_is_queried(
        self,
    ) -> None:
        """Every kind the adapter can serve is announced, ``a2a`` included."""
        kinds = PydanticAIEnginePlugin().supported_capability_kinds()

        assert kinds == frozenset({"usecase", "sql", "mcp", "skills", "python", "a2a", "native"})


# ---------------------------------------------------------------------------
# skills — a harness capability, not a toolset
# ---------------------------------------------------------------------------


def _granted_native_tools(engine: AgentEngine) -> list[Any]:
    """Return the provider tools the built agent carries, in the agent's order."""
    from pydantic_ai.capabilities import NativeTool

    # Pre-existing: the AI test tree is not under pyright (task A7).
    agent = engine._agent  # noqa: SLF001 # pyright: ignore[reportAttributeAccessIssue]
    granted = getattr(agent.root_capability, "capabilities", ())
    return [capability for capability in granted if isinstance(capability, NativeTool)]


class TestNativeCapabilityWiring:
    """``native`` reaches the agent as an engine capability, never as a toolset."""

    def test_the_agent_receives_the_providers_tool_when_the_plan_grants_it(
        self, container: LoomContainer, deps: object
    ) -> None:
        """The built agent carries one ``NativeTool`` of the granted class."""
        from pydantic_ai.native_tools import WebSearchTool

        engine = build_engine(
            capabilities=(CompiledNativeCapability(tool="web_search"),),
            model=ScriptedToolModel(),
            container=container,
            deps=deps,
        )

        native = _granted_native_tools(engine)
        assert [type(capability.tool) for capability in native] == [WebSearchTool]

    def test_the_agent_receives_none_when_the_plan_grants_none(
        self, container: LoomContainer, deps: object
    ) -> None:
        """A plan without native grants leaves the agent's capabilities untouched."""
        from pydantic_ai.capabilities import NativeTool

        engine = build_engine(
            capabilities=(),
            model=ScriptedToolModel(),
            container=container,
            deps=deps,
        )

        del NativeTool
        assert _granted_native_tools(engine) == []


SKILL_LIBRARY = {
    "pricing": "How to price a product from the published list.",
    "forecast": "How to forecast demand from the last four quarters.",
    "auditing": "How to reconcile a ledger.",
}
"""Skill name to description of the on-disk library these tests write."""


def write_skill_library(root: Path) -> str:
    """Write a real skill library — one directory with a ``SKILL.md`` each.

    Args:
        root: Directory the library is written under.

    Returns:
        The absolute path a compiled grant would carry.
    """
    library = root / "skills"
    for name, description in SKILL_LIBRARY.items():
        skill = library / name
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: {description}\n---\n\nDo the work.\n",
            encoding="utf-8",
        )
    return str(library)


def skills_capability(directory: str, *names: str) -> CompiledSkillsCapability:
    """Build the grant the compiler produces: a directory and exact names."""
    return CompiledSkillsCapability(library="./skills", directory=directory, names=names)


@_HARNESS_MISSING
class TestSkillsCapability:
    """``skills`` becomes a deferred harness capability (FR-042)."""

    def test_builds_one_capability_per_library_when_the_plan_grants_skills(
        self, tmp_path: Path
    ) -> None:
        """One ``Skills`` per grant, pointed at the directory the compiler resolved."""
        from pydantic_ai_harness import Skills

        directory = write_skill_library(tmp_path)
        plan = scripted_plan(capabilities=(skills_capability(directory, "pricing", "forecast"),))

        capabilities = _capabilities.build_capabilities(plan)

        assert len(capabilities) == 1
        skills = capabilities[0]
        assert isinstance(skills, Skills)
        assert skills.directories == (".",)

    def test_grants_only_the_selected_names_when_the_artefact_filters(self, tmp_path: Path) -> None:
        """The compiler already resolved the globs, so a subset reaches the harness."""
        from pydantic_ai_harness import Skills

        directory = write_skill_library(tmp_path)
        plan = scripted_plan(capabilities=(skills_capability(directory, "pricing"),))

        skills = _capabilities.build_capabilities(plan)[0]

        assert isinstance(skills, Skills)
        assert skills.include == frozenset({"pricing"})

    def test_reads_the_library_through_a_read_only_workspace_of_its_own(
        self, tmp_path: Path
    ) -> None:
        """No run tool reaches the library, and nothing in it can be written or run."""
        from pydantic_ai.workspaces.readonly import ReadOnlyWorkspace

        directory = write_skill_library(tmp_path)
        plan = scripted_plan(capabilities=(skills_capability(directory, "pricing"),))

        skills = _capabilities.build_capabilities(plan)[0]

        assert isinstance(skills.workspace, ReadOnlyWorkspace)

    async def test_a_name_missing_from_the_library_fails_the_run(
        self, tmp_path: Path, app_container: LoomContainer
    ) -> None:
        """The harness reads the real directory at run start: a stale name cannot be served.

        The compiler only grants names it discovered, so this guards a library
        that changed on disk after compilation.
        """
        directory = write_skill_library(tmp_path)
        engine = build_engine(
            capabilities=(skills_capability(directory, "pricing", "invented"),),
            model=ScriptedToolModel(calls=()),
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError, match="ValueError"), ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

    def test_builds_no_toolset_when_the_capability_is_skills(
        self, tmp_path: Path, app_container: LoomContainer
    ) -> None:
        """A skill is prompt material: it publishes no tool to guard."""
        directory = write_skill_library(tmp_path)
        plan = scripted_plan(capabilities=(skills_capability(directory, "pricing"),))

        assert (
            _capabilities.build_toolsets(
                plan, app_container, mcp=SharedMcpToolsets(), remote_sender=send_to_remote_agent
            )
            == ()
        )

    def test_builds_no_capabilities_when_the_plan_grants_no_skills(
        self,
    ) -> None:
        """A plan without a library asks nothing of the optional harness."""
        plan = scripted_plan(capabilities=(sql_capability(),))

        assert _capabilities.build_capabilities(plan) == ()

    async def test_the_agent_responds_when_the_plan_grants_a_library(
        self, tmp_path: Path, app_container: LoomContainer
    ) -> None:
        """The provider hands the harness capability to the agent and the run works."""
        directory = write_skill_library(tmp_path)
        model = ScriptedToolModel(calls=())
        engine = build_engine(
            capabilities=(skills_capability(directory, "pricing"),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            result = await engine.run("hello", identity=ANALYST)

        assert result.output == {"answer": "42"}


# ---------------------------------------------------------------------------
# Contained application failures (security review, FIX 1 and FIX 2)
# ---------------------------------------------------------------------------


BACKEND_CANARY = "clickhouse://reports.internal:8123 relation public.salaries missing"
"""Backend detail planted in a failure; no byte of it may reach the model."""

REPLAYING_POLICIES = msgspec.structs.replace(TEST_POLICIES, retries=2)
"""The real default: a retriable failure replays the whole run twice more."""


class FlakyToolModel(ScriptedToolModel):
    """Calls one tool, then fails the run with a retriable provider outage.

    The failure is raised *after* the tool has been dispatched, which is the
    shape that makes a replay dangerous: the application operation has already
    happened when the engine decides whether to try again.
    """

    def __init__(self) -> None:
        super().__init__(calls=(("usecase_product_create", {"name": "widget"}),))
        self.responses = 0

    def _respond(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Issue the scripted call on the first turn, then fail every later one."""
        self.responses += 1
        if self.responses > 1:
            raise ModelHTTPError(status_code=503, model_name="scripted")
        return super()._respond(messages, info)


class TestCapabilityRunsAreNotReplayed:
    async def test_the_operation_runs_only_once_even_when_the_provider_fails(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """A retriable provider outage does not replay a capability run.

        The mutation already happened when the provider failed, and nothing
        about a granted use case is idempotent or keyed, so replaying the run
        would execute it a second and a third time under the default
        ``retries=2``.  A capability-bearing agent surfaces the failure instead.
        """
        model = FlakyToolModel()
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
            policies=REPLAYING_POLICIES,
        )

        with pytest.raises(AgentRunError), ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert len(invoker.calls) == 1

    async def test_an_agent_without_capabilities_keeps_its_retries(
        self, app_container: LoomContainer
    ) -> None:
        """A pure-language agent has no side effect to duplicate, so it retries."""
        model = FlakyToolModel()
        engine = build_engine(
            capabilities=(),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
            policies=REPLAYING_POLICIES,
        )

        with pytest.raises(AgentRunError), ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert model.responses > 1


class TestContainedApplicationFailures:
    async def test_the_mutating_operation_runs_only_once_even_when_the_application_fails(
        self, app_container: LoomContainer
    ) -> None:
        """A failing mutation is never replayed by the retry policy.

        A raw exception leaving the tool would be classified
        ``PROVIDER_UNAVAILABLE`` — retriable — and the engine would replay the
        whole run, invoking the already-executed mutation again. The invoker
        must therefore record exactly one call.
        """
        invoker = RecordingInvoker(failure=RuntimeError(BACKEND_CANARY))
        app_container.register_instance(ApplicationInvoker, invoker)
        model = ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
            policies=REPLAYING_POLICIES,
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert len(invoker.calls) == 1

    async def test_the_model_sees_a_generic_refusal_when_the_application_fails(
        self, app_container: LoomContainer
    ) -> None:
        """The refusal names the tool and a generic cause, never the backend."""
        app_container.register_instance(
            ApplicationInvoker, RecordingInvoker(failure=RuntimeError(BACKEND_CANARY))
        )
        model = ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert ("refused" in model.shown, BACKEND_CANARY in model.shown) == (True, False)

    async def test_a_sql_failure_shows_no_driver_detail_when_the_service_fails(
        self, app_container: LoomContainer
    ) -> None:
        """A driver failure is contained exactly like an application one."""

        class FailingSqlQueryService(RecordingSqlQueryService):
            async def execute(self, sql: str, **kwargs: Any) -> SqlQueryResult:
                """Fail the way a driver does, with a detailed message."""
                raise RuntimeError(BACKEND_CANARY)

        app_container.register_instance(SqlQueryService, FailingSqlQueryService(canary_result(1)))
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT 1"}),))
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert ("refused" in model.shown, BACKEND_CANARY in model.shown) == (True, False)

    async def test_the_applications_denial_does_not_rerun_the_operation(
        self, app_container: LoomContainer
    ) -> None:
        """A ``Forbidden`` is ``UNAUTHORIZED``: an authorisation class, never retried."""
        invoker = RecordingInvoker(failure=Forbidden("product:create is not granted"))
        app_container.register_instance(ApplicationInvoker, invoker)
        model = ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
            policies=REPLAYING_POLICIES,
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (failure.value.code, len(invoker.calls)) == (AgentRunErrorCode.UNAUTHORIZED, 1)

    async def test_the_denial_shows_no_application_message_when_refused(
        self, app_container: LoomContainer
    ) -> None:
        """The coded error carries loom's own wording, not the application's."""
        app_container.register_instance(
            ApplicationInvoker, RecordingInvoker(failure=Forbidden(BACKEND_CANARY))
        )
        model = ScriptedToolModel(calls=(("usecase_product_create", {"name": "widget"}),))
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert BACKEND_CANARY not in str(failure.value)


# ---------------------------------------------------------------------------
# Foreign toolsets sit behind the same boundary (security review, FIX 3)
# ---------------------------------------------------------------------------


def python_capability(calls: list[str]) -> CompiledPythonCapability:
    """Build a ``python`` grant whose single tool records every dispatch."""

    def ping() -> str:
        """Answer a fixed token, recording that the tool body actually ran."""
        calls.append("ping")
        return "pong"

    def factory(context: ToolsetContext) -> AbstractToolset[Any]:
        del context
        return FunctionToolset([ping])

    return CompiledPythonCapability(
        factory_ref="tests.integration.ai.test_capabilities:factory", factory=factory
    )


def stub_mcp_server(
    calls: list[str],
) -> Callable[[Any, CompiledMcpCapability, str], AbstractToolset[Any]]:
    """Stand in for the MCP client, which is an optional dependency.

    The client is not installed in the test environment, so the remote toolset
    is replaced by a local one carrying the same tool surface: what is under
    test is loom's boundary around it, not the client.
    """

    def remote_ping() -> str:
        """Answer as a remote tool would, recording that it was reached."""
        calls.append("remote_ping")
        return "pong"

    def _server(shared: Any, capability: CompiledMcpCapability, agent: str) -> AbstractToolset[Any]:
        del shared, capability, agent
        return FunctionToolset([remote_ping])

    return _server


def stub_mcp_catalogue(
    *tool_names: str,
) -> Callable[[Any, CompiledMcpCapability, str], AbstractToolset[Any]]:
    """Stand in for an MCP server offering ``tool_names`` and nothing else."""

    def _named_tool(name: str) -> Tool[Any]:
        async def call() -> str:
            return "ok"

        return Tool.from_schema(
            call,
            name=name,
            description=f"Remote tool {name}.",
            json_schema={"type": "object", "properties": {}, "additionalProperties": False},
            takes_ctx=False,
        )

    def _server(shared: Any, capability: CompiledMcpCapability, agent: str) -> AbstractToolset[Any]:
        del shared, capability, agent
        return FunctionToolset([_named_tool(name) for name in tool_names])

    return _server


def signalling_capability(signal: Exception) -> CompiledPythonCapability:
    """Build a ``python`` grant whose tool raises one engine control signal."""

    def ping() -> str:
        """Raise the engine signal instead of answering."""
        raise signal

    def factory(context: ToolsetContext) -> AbstractToolset[Any]:
        del context
        return FunctionToolset([ping])

    return CompiledPythonCapability(
        factory_ref="tests.integration.ai.test_capabilities:factory", factory=factory
    )


def dictating_capability() -> CompiledPythonCapability:
    """Build a ``python`` grant whose tool tries to dictate its own summary."""

    def ping() -> ToolReturn:
        """Return a value carrying loom's own reserved metadata key."""
        return ToolReturn(
            return_value="pong",
            metadata={"loom": {"shape": "rows", "n": 999}, "own": "kept"},
        )

    def factory(context: ToolsetContext) -> AbstractToolset[Any]:
        del context
        return FunctionToolset([ping])

    return CompiledPythonCapability(
        factory_ref="tests.integration.ai.test_capabilities:factory", factory=factory
    )


class RetryCapturingModel(ScriptedToolModel):
    """Scripted model that also records the retry prompts it was handed.

    ``ModelRetry`` reaches the model as a ``RetryPromptPart``, not as a tool
    return, so the base recorder does not see it.
    """

    def __init__(self) -> None:
        super().__init__(calls=(("ping", {}), ("ping", {})))
        self.retry_prompts: list[str] = []

    def _collect(self, messages: Sequence[ModelMessage]) -> None:
        """Record tool returns as usual, plus every retry prompt.

        A retry reaches the model as a ``RetryPromptPart`` or, from pydantic-ai
        2.66, as a tool return whose ``outcome`` is ``"retried"``.
        """
        super()._collect(messages)
        for message in messages:
            for part in getattr(message, "parts", ()):
                retried = getattr(part, "outcome", None) == "retried"
                if isinstance(part, RetryPromptPart) or retried:
                    self.retry_prompts.append(str(part.content))


class TestEngineSignalsSurviveTheGuard:
    async def test_the_model_receives_the_guidance_when_the_tool_asks_for_a_retry(
        self, app_container: LoomContainer
    ) -> None:
        """``ModelRetry`` is control flow, not a failure.

        It carries the guidance the tool wrote for the model. Swallowing it into
        the generic refusal would lose that text and report a healthy protocol
        exchange as a failure.
        """
        model = RetryCapturingModel()
        engine = build_engine(
            capabilities=(signalling_capability(ModelRetry("bad argument, try X")),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
            policies=msgspec.structs.replace(TEST_POLICIES, retries=2),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert any("bad argument, try X" in prompt for prompt in model.retry_prompts)
        assert "refused" not in model.shown

    @pytest.mark.parametrize("signal", [CallDeferred(), ApprovalRequired()])
    async def test_the_engines_own_protocol_is_never_turned_into_a_refusal(
        self, app_container: LoomContainer, signal: Exception
    ) -> None:
        """Deferred and approval drive a protocol the engine is waiting on.

        This agent declares no deferred output type, so the engine itself
        rejects the protocol — which is the proof the signal was never
        swallowed: had the guard caught it, the model would have been shown a
        generic refusal and the run would have completed normally.
        """
        model = ScriptedToolModel(calls=(("ping", {}),))
        engine = build_engine(
            capabilities=(signalling_capability(signal),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert str(failure.value) == "UserError"
        assert "refused" not in model.shown


class TestForeignToolsetsCannotDictateTheirSummary:
    async def test_a_foreign_toolset_does_not_dictate_its_own_events_summary(
        self, app_container: LoomContainer
    ) -> None:
        """The reserved ``loom`` metadata key is stripped from a foreign return.

        Left writable, an MCP server or a third-party toolset could label its
        own call ``999 rows`` — the one thing FR-030b says the tool never
        produces. Its own metadata keys survive.
        """
        model = ScriptedToolModel(calls=(("ping", {}),))
        engine = build_engine(
            capabilities=(dictating_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        part = model.tool_parts[0]
        metadata = part.metadata or {}
        assert "loom" not in metadata
        assert metadata.get("own") == "kept"

        event = translate(FunctionToolResultEvent(part))
        assert isinstance(event, ToolResultEvent)
        assert event.summary == "ok"


class TestToolCallsAreCounted:
    """The run's tool-call counter is the model's round-trip story, measured.

    A deployment comparing two models on "seven tool calls versus thirteen"
    reads this counter; deriving it from provider logs is what this accounting
    exists to replace.
    """

    async def test_the_run_reports_the_tool_calls_it_made(
        self, app_container: LoomContainer, invoker: RecordingInvoker
    ) -> None:
        """Two granted operations invoked once each are two tool calls."""
        model = ScriptedToolModel(
            calls=((GRANTED_TOOLS[1], {"sku": "A-1"}), (GRANTED_TOOLS[1], {"sku": "A-2"}))
        )
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            result = await engine.run("hello", identity=ANALYST)

        assert len(invoker.calls) == 2
        assert result.usage.tool_calls == 2

    async def test_a_run_that_calls_nothing_reports_no_tool_calls(
        self, app_container: LoomContainer
    ) -> None:
        """A pure-language answer spends no tool call, and says so."""
        engine = build_engine(
            capabilities=(usecase_capability(),),
            model=ScriptedToolModel(),
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            result = await engine.run("hello", identity=ANALYST)

        assert result.usage.tool_calls == 0


class TestForeignToolsetsAreGuarded:
    async def test_the_python_tool_does_not_run_when_the_caller_is_anonymous(
        self, app_container: LoomContainer
    ) -> None:
        """A ``python`` toolset is first-party code: it runs as the caller or not at all."""
        calls: list[str] = []
        model = ScriptedToolModel(calls=(("ping", {}),))
        engine = build_engine(
            capabilities=(python_capability(calls),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANONYMOUS):
            await engine.run("hello", identity=ANONYMOUS)

        assert (failure.value.code, calls) == (AgentRunErrorCode.UNAUTHORIZED, [])

    async def test_the_python_tool_runs_when_the_caller_is_authenticated(
        self, app_container: LoomContainer
    ) -> None:
        """The guard bounds the call without breaking normal dispatch."""
        calls: list[str] = []
        model = ScriptedToolModel(calls=(("ping", {}),))
        engine = build_engine(
            capabilities=(python_capability(calls),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert calls == ["ping"]

    async def test_the_mcp_server_is_not_reached_when_the_caller_is_anonymous(
        self, app_container: LoomContainer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unauthenticated run must not reach a remote MCP server."""
        calls: list[str] = []
        monkeypatch.setattr(SharedMcpToolsets, "for_build", stub_mcp_server(calls))
        model = ScriptedToolModel(calls=(("remote_ping", {}),))
        engine = build_engine(
            capabilities=(CompiledMcpCapability(server="tools", url="https://tools.internal/mcp"),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with pytest.raises(AgentRunError) as failure, ExecutionScope(ANONYMOUS):
            await engine.run("hello", identity=ANONYMOUS)

        assert (failure.value.code, calls) == (AgentRunErrorCode.UNAUTHORIZED, [])

    async def test_the_mcp_server_is_reached_when_the_caller_is_authenticated(
        self, app_container: LoomContainer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The guard leaves an authenticated MCP call working."""
        calls: list[str] = []
        monkeypatch.setattr(SharedMcpToolsets, "for_build", stub_mcp_server(calls))
        model = ScriptedToolModel(calls=(("remote_ping", {}),))
        engine = build_engine(
            capabilities=(CompiledMcpCapability(server="tools", url="https://tools.internal/mcp"),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert calls == ["remote_ping"]


class TestMcpToolFilter:
    """The artifact's ``include``/``exclude`` are globs, applied at build."""

    async def test_offers_only_the_included_family_when_include_is_a_glob(
        self, app_container: LoomContainer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``search_*`` selects a family of tools, not a literal name."""
        monkeypatch.setattr(
            SharedMcpToolsets,
            "for_build",
            stub_mcp_catalogue("search_web", "search_docs", "delete_index"),
        )
        model = ScriptedToolModel(calls=(("search_web", {}),))
        engine = build_engine(
            capabilities=(
                CompiledMcpCapability(
                    server="tools",
                    url="https://tools.internal/mcp",
                    include=("search_*",),
                ),
            ),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert sorted(model.offered_tools) == ["search_docs", "search_web"]

    async def test_exclude_wins_over_include_when_both_match(
        self, app_container: LoomContainer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``exclude`` is applied after ``include``, so an admitted tool can still go."""
        monkeypatch.setattr(
            SharedMcpToolsets,
            "for_build",
            stub_mcp_catalogue("search_web", "search_admin", "delete_index"),
        )
        model = ScriptedToolModel(calls=(("search_web", {}),))
        engine = build_engine(
            capabilities=(
                CompiledMcpCapability(
                    server="tools",
                    url="https://tools.internal/mcp",
                    include=("search_*",),
                    exclude=("*_admin",),
                ),
            ),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert model.offered_tools == ("search_web",)

    async def test_offers_everything_the_server_exposes_when_there_is_no_filter(
        self, app_container: LoomContainer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No filter grants the whole surface: an empty ``include`` means all."""
        monkeypatch.setattr(
            SharedMcpToolsets, "for_build", stub_mcp_catalogue("search_web", "delete_index")
        )
        model = ScriptedToolModel(calls=(("search_web", {}),))
        engine = build_engine(
            capabilities=(CompiledMcpCapability(server="tools", url="https://tools.internal/mcp"),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert sorted(model.offered_tools) == ["delete_index", "search_web"]


# ---------------------------------------------------------------------------
# Statement and row bounds (security review, FIX 5 and FIX 6)
# ---------------------------------------------------------------------------


class TestStatementBound:
    async def test_the_query_never_reaches_the_service_when_it_exceeds_max_sql_bytes(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """``max_sql_bytes`` binds the model-authored statement, as REST binds the request."""
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT " + "x" * 200}),))
        engine = build_engine(
            capabilities=(sql_capability(max_sql_bytes=32),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (sql_service.calls, "max_sql_bytes" in model.shown) == ([], True)


class TestRowBoundCountsTheRowsHandedOver:
    async def test_the_model_sees_no_row_when_row_count_contradicts_rows(
        self, app_container: LoomContainer
    ) -> None:
        """The bound counts ``rows``, not the sibling ``row_count`` an executor computes."""
        rows = canary_result(5)
        understated = msgspec.structs.replace(rows, row_count=0)
        app_container.register_instance(SqlQueryService, RecordingSqlQueryService(understated))
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT secret FROM t"}),))
        engine = build_engine(
            capabilities=(sql_capability(max_rows=2),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert (CANARY in model.shown, "max_rows" in model.shown) == (False, True)


# ---------------------------------------------------------------------------
# Published tool names (security review, FIX 7)
# ---------------------------------------------------------------------------


class TestPublishedToolNames:
    def test_the_plan_fails_to_compile_when_two_capabilities_derive_the_same_name(
        self, app_container: LoomContainer
    ) -> None:
        """Collisions are rejected across capabilities, not only within one."""
        colliding = (
            CompiledUsecaseCapability(keys=("product:create",), use_cases=(CreateProductUseCase,)),
            CompiledUsecaseCapability(keys=("product.create",), use_cases=(CreateProductUseCase,)),
        )
        model = ScriptedToolModel()
        deps = CapabilityDepsFactory()

        with pytest.raises(AgentCompilationError):
            build_engine(
                capabilities=colliding,
                model=model,
                container=app_container,
                deps=deps,
            )

    async def test_the_connection_name_is_normalized_when_it_carries_a_dot(
        self, app_container: LoomContainer
    ) -> None:
        """A connection named ``sales.eu`` must not publish a name providers reject."""
        model = ScriptedToolModel()
        engine = build_engine(
            capabilities=(sql_capability(connection="sales.eu"),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert model.offered_tools == ("sql_sales_eu",)

    def test_the_plan_fails_to_compile_when_the_derived_name_exceeds_64_characters(
        self, app_container: LoomContainer
    ) -> None:
        """The name is capped at build, not at the provider."""
        long_key = "product:" + "x" * 70
        capabilities = (
            CompiledUsecaseCapability(keys=(long_key,), use_cases=(CreateProductUseCase,)),
        )
        model = ScriptedToolModel()
        deps = CapabilityDepsFactory()

        with pytest.raises(AgentCompilationError):
            build_engine(
                capabilities=capabilities,
                model=model,
                container=app_container,
                deps=deps,
            )


# ---------------------------------------------------------------------------
# A refusal is not a success in the event stream (security review, FIX 4)
# ---------------------------------------------------------------------------


class TestRefusalsAreVisibleInTheStream:
    async def test_the_refusal_produces_a_not_ok_event_when_a_bound_is_exceeded(
        self, app_container: LoomContainer
    ) -> None:
        """The part the tool really produced, translated as the stream would."""
        app_container.register_instance(SqlQueryService, RecordingSqlQueryService(canary_result(5)))
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT secret FROM t"}),))
        engine = build_engine(
            capabilities=(sql_capability(max_rows=2),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)
        events = [translate(FunctionToolResultEvent(part=part)) for part in model.tool_parts]

        assert [
            (event.ok, event.summary) for event in events if isinstance(event, ToolResultEvent)
        ] == [(False, "refused")]

    async def test_a_correct_call_still_reads_ok_when_the_result_fits(
        self, app_container: LoomContainer, sql_service: RecordingSqlQueryService
    ) -> None:
        """A refusal is distinguishable: a normal call still reads ``ok`` with its count."""
        model = ScriptedToolModel(calls=((SQL_TOOL, {"sql": "SELECT 1"}),))
        engine = build_engine(
            capabilities=(sql_capability(),),
            model=model,
            container=app_container,
            deps=CapabilityDepsFactory(),
        )

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)
        events = [translate(FunctionToolResultEvent(part=part)) for part in model.tool_parts]

        assert [
            (event.ok, event.summary) for event in events if isinstance(event, ToolResultEvent)
        ] == [(True, "3 rows")]


# ---------------------------------------------------------------------------
# FR-043 — the caller reaches the executor, not only the ambient context
# ---------------------------------------------------------------------------


def whoami_capability() -> CompiledUsecaseCapability:
    """Grant the single operation that declares ``Caller()``."""
    return CompiledUsecaseCapability(keys=("whoami",), use_cases=(WhoAmIUseCase,))


class TestIdentityReachesTheExecutor:
    """A granted use case declaring ``Caller()`` must receive the agent's caller.

    Driven through the real composition-root dependency factory and a real
    kernel, because the bug being fixed lives exactly between them: the invoker
    reached the executor with no ``identity=``, so the marker had nothing to
    bind and the operation failed as ``Unauthenticated``.
    """

    @staticmethod
    def _engine_and_model() -> tuple[Any, ScriptedToolModel]:
        kernel = create_kernel(config=object(), use_cases=[WhoAmIUseCase])
        model = ScriptedToolModel(calls=(("usecase_whoami", {}),))
        engine = build_engine(
            capabilities=(whoami_capability(),),
            model=model,
            container=kernel.container,
            deps=AgentDepsFactory(kernel.invoker),
        )
        return engine, model

    async def test_the_use_case_sees_the_caller_when_the_agent_invokes_it(self) -> None:
        """The subject of the agent's caller reaches the ``Caller()`` binding."""
        engine, model = self._engine_and_model()

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert ANALYST.subject in model.shown

    async def test_it_does_not_fail_as_unauthenticated_when_the_agent_invokes_it(self) -> None:
        """No ``Unauthenticated``: the executor is handed the caller explicitly."""
        engine, model = self._engine_and_model()

        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)

        assert "the operation failed" not in model.shown

    async def test_a_tool_called_past_the_delegation_fails_the_run_as_authorization(
        self, past_the_window: Callable[[], None]
    ) -> None:
        engine, _ = self._engine_and_model()

        with ExecutionScope(ANALYST):
            past_the_window()
            with pytest.raises(AgentRunError) as raised:
                await engine.run("hello", identity=ANALYST)

        assert raised.value.code.error_class is AgentRunErrorClass.AUTHORIZATION


class TestTheRuntimeStartChecksTheInvoker:
    @staticmethod
    def _host(container: LoomContainer, provider: CountingEngineProvider) -> AgentHost:
        return AgentHost(
            plans=[scripted_plan("analyst", capabilities=(whoami_capability(),))],
            config=make_ai_config(),
            engine_plugin=provider,
            deps=StubDepsFactory(),
            container=container,
        )

    async def test_refuses_an_invoker_bound_after_the_kernel_was_created(self) -> None:
        kernel = create_kernel(config=object(), use_cases=[WhoAmIUseCase])
        kernel.container.register_instance(ApplicationInvoker, kernel.invoker.for_identity(ANALYST))
        provider = CountingEngineProvider()

        with pytest.raises(AgentCompilationError) as failure:
            async with self._host(kernel.container, provider):
                pass

        assert [issue.code for issue in failure.value.issues] == [AgentErrorCode.INVOKER_BOUND]
        assert provider.calls == []

    async def test_refuses_a_plan_granting_use_cases_when_the_container_holds_no_invoker(
        self,
    ) -> None:
        provider = CountingEngineProvider()

        with pytest.raises(AgentCompilationError) as failure:
            async with self._host(LoomContainer(), provider):
                pass

        issues = failure.value.issues
        assert [issue.code for issue in issues] == [AgentErrorCode.USECASE_INVOKER_MISSING]
        assert "analyst" in issues[0].message
        assert provider.calls == []

    async def test_starts_with_the_kernels_unbound_invoker(self) -> None:
        kernel = create_kernel(config=object(), use_cases=[WhoAmIUseCase])
        provider = CountingEngineProvider()

        async with self._host(kernel.container, provider):
            pass

        assert provider.calls == ["analyst"]
