"""A native carrier's tools act as the identity acting, and are refused past its delegation."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import pytest

from loom.ai.compiler import CompiledUsecaseCapability
from loom.ai.engines.pydantic_ai import NativeAgent
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.core.di import LoomContainer
from loom.core.errors import Unauthenticated
from loom.core.execution import ExecutionScope
from loom.core.identity import Identity
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.stores.repository.registration import classify_key
from loom.core.stores.sql.service import SqlQueryService
from loom.core.use_case import Caller, UseCase
from loom.core.use_case.factory import main_repository
from tests.helpers.agents import RecordingDepsFactory
from tests.helpers.lifecycle import EventCollector
from tests.helpers.pydantic_ai_engine import ScriptedToolModel
from tests.integration.ai.test_capabilities import (
    ALLOWED_ROLE,
    ANALYST,
    ROLELESS,
    SQL_TOOL,
    RecordingSqlQueryService,
    canary_result,
    sql_capability,
)

from .doubles import ALICE, alice_guard

BOB = Identity(subject="acme-bob", roles=("analyst",), mechanism="test")


def _drive(native: NativeAgent) -> Any:
    return native.agent.run("hello", deps=native.deps)


def _leaf(error: BaseException) -> BaseException:
    while isinstance(error, BaseExceptionGroup) and len(error.exceptions) == 1:
        error = error.exceptions[0]
    return error


class TestARetainedCarrier:
    async def test_is_refused_past_the_delegation_with_no_backend_call(
        self, carrier: Any, past_the_window: Callable[[], None]
    ) -> None:
        native, _guard, calls, _recorder = carrier
        release = asyncio.Event()

        async def later() -> object:
            await release.wait()
            return await _drive(native)

        with ExecutionScope(ALICE):
            task = asyncio.get_running_loop().create_task(later())
        past_the_window()
        release.set()

        with pytest.raises(BaseException) as refused:  # noqa: PT011 - the group is unwrapped below
            await task

        assert isinstance(_leaf(refused.value), Unauthenticated)
        assert calls == []

    async def test_runs_its_tools_inside_its_guard_as_its_caller(self, carrier: Any) -> None:
        native, guard, calls, recorder = carrier

        async with guard():
            await _drive(native)

        assert len(calls) == 1
        assert recorder.acting_at_start(Scope.TOOL) == [ALICE.subject]

    @pytest.mark.parametrize("acting", [ALICE, BOB], ids=["its-caller", "another-caller"])
    async def test_runs_its_tools_as_the_identity_acting(
        self, carrier: Any, acting: Identity
    ) -> None:
        native, _guard, calls, recorder = carrier

        with ExecutionScope(acting):
            await _drive(native)

        assert len(calls) == 1
        assert recorder.acting_at_start(Scope.TOOL) == [acting.subject]


@dataclass
class CallersSeen:
    """Every caller :class:`AcmeCallerProbe` ran as, in order."""

    callers: list[Identity] = field(default_factory=list)


class AcmeCallerProbe(UseCase[object, str]):
    """A granted use case recording the caller its execution acts as."""

    def __init__(self, seen: CallersSeen) -> None:
        self._seen = seen

    async def execute(self, caller: Identity = Caller()) -> str:
        self._seen.callers.append(caller)
        return caller.subject


class Governed:
    """A carrier retained for one caller over a ``usecase`` or ``sql`` grant, and what it reached.

    The bundles are the composition root's, over a real executor.

    Args:
        kind: ``usecase`` or ``sql``.
    """

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.seen = CallersSeen()
        self.sql = RecordingSqlQueryService(canary_result(1))
        self.recorder = EventCollector()
        self.deps = RecordingDepsFactory((AcmeCallerProbe,))

    def built_for(self, identity: Identity) -> NativeAgent:
        """Build the carrier, its bundle built for *identity*."""
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        container.register_instance(Observability, Observability([self.recorder]))
        container.register_instance(CallersSeen, self.seen)
        container.register_instance(SqlQueryService, self.sql)
        self.deps.registered_in(container)
        if self.kind == "usecase":
            capability: Any = CompiledUsecaseCapability(
                keys=("acme:probe",), use_cases=(AcmeCallerProbe,)
            )
            call: tuple[str, dict[str, Any]] = ("usecase_acme_probe", {})
        else:
            capability, call = sql_capability(), (SQL_TOOL, {"sql": "SELECT 1"})
        engine: Any = ScriptedToolModel(calls=(call,)).engine(
            capabilities=(capability,),
            container=container,
            deps=self.deps,
        )
        return engine.native(identity=identity, guard=alice_guard).native

    @property
    def reached(self) -> list[object]:
        """What the backend saw each call act as: the use case's caller, or the query's roles."""
        if self.kind == "usecase":
            return list(self.seen.callers)
        return [call.roles for call in self.sql.calls]

    def reached_acting_as(self, identity: Identity) -> list[object]:
        """What :attr:`reached` holds for one call acting as *identity*."""
        return [identity] if self.kind == "usecase" else [(ALLOWED_ROLE,)]


@pytest.fixture(params=["usecase", "sql"])
def governed(request: pytest.FixtureRequest) -> Governed:
    """A ``usecase`` or ``sql`` carrier and its recording backends."""
    return Governed(request.param)


class TestARetainedGovernedCarrier:
    async def test_acts_as_the_identity_acting_not_the_one_it_was_built_for(
        self, governed: Governed
    ) -> None:
        native = governed.built_for(ROLELESS)

        with ExecutionScope(ANALYST):
            await _drive(native)

        assert governed.reached == governed.reached_acting_as(ANALYST)
        assert governed.recorder.acting_at_start(Scope.TOOL) == [ANALYST.subject]

    async def test_a_query_acting_without_an_allowed_role_is_refused(self) -> None:
        governed = Governed("sql")
        native = governed.built_for(ANALYST)

        with pytest.raises(AgentRunError) as refused, ExecutionScope(ROLELESS):
            await _drive(native)

        assert (refused.value.code, governed.reached) == (AgentRunErrorCode.UNAUTHORIZED, [])

    async def test_is_refused_past_the_delegation_with_no_backend_call(
        self, governed: Governed, past_the_window: Callable[[], None]
    ) -> None:
        native = governed.built_for(ANALYST)
        release = asyncio.Event()

        async def later() -> object:
            await release.wait()
            return await _drive(native)

        with ExecutionScope(ANALYST):
            task = asyncio.get_running_loop().create_task(later())
        past_the_window()
        release.set()

        with pytest.raises(BaseException) as refused:  # noqa: PT011 - the group is unwrapped below
            await task

        assert isinstance(_leaf(refused.value), Unauthenticated)
        assert governed.reached == []
