"""The executor fixes the identity an execution acts as, and refuses nestings that would leak it."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, nullcontext
from functools import partial
from typing import Any, ClassVar, cast

import pytest

from loom.core.authz import Decision, ElevableScope, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.authz.elevation import ElevationFrame, ReadOnlyElevation
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.engine.observation import UseCaseEvent
from loom.core.errors import NestedElevation, NestedIdentityMismatch, UndeclaredStoreWrite
from loom.core.identity import (
    Identity,
    IdentityFixed,
    current_caller,
    current_identity,
    set_identity,
)
from loom.core.job.job import Job
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import InvocationScope
from loom.core.use_case.factory import UseCaseFactory
from loom.core.use_case.invoker import AppInvoker
from loom.core.use_case.registry import UseCaseRegistry
from loom.testing import make
from tests.helpers.delegation import acting_as
from tests.helpers.jobs import InlineServiceFixture
from tests.helpers.loggers import CapturedLog
from tests.unit.core.authz._elevation_doubles import FakeSink
from tests.unit.core.engine._lifecycle_doubles import Body, Log, Run, StubUnitOfWorkFactory

ANA = Identity(subject="ana", mechanism="test")
BOB = Identity(subject="bob", mechanism="test")
WRITE = Permission("rows.write")
CATALOG = RoleCatalog((WRITE,), (Role("editor", (WRITE,)),))
BOUNDARY = Scope.from_segments("b1")
DECISION = make(
    Decision, is_allowed=True, grant=make(Grant, subject="ana", role="editor", scope=BOUNDARY)
)
REFUSED_JOIN = "Child would join the open unit of work as another identity"


class Parent(Run):
    pass


class ReadParent(Run):
    read_only: ClassVar[bool] = True


class Child(Run):
    pass


class ReadChild(Run):
    read_only: ClassVar[bool] = True


class Interrupted(BaseException):
    """Stands in for an interruption the executor must not swallow."""


class WhoAmIJob(Job[Identity]):
    async def execute(self) -> Identity:
        return current_identity()


class _Factory:
    def build(self, use_case_type: type[Any]) -> Any:
        return use_case_type() if issubclass(use_case_type, Job) else use_case_type(_whoami)


async def _whoami() -> Identity:
    return current_identity()


async def _caught(call: Body) -> BaseException | None:
    try:
        await call()
    except (NestedElevation, NestedIdentityMismatch) as exc:
        return exc
    return None


@pytest.fixture
def sink() -> FakeSink:
    return make(FakeSink, is_open=True)


@pytest.fixture
def executor(sink: FakeSink) -> UseCaseExecutor:
    return UseCaseExecutor(
        UseCaseCompiler(),
        coordinator=OrderedCommits({DEFAULT_STORE: StubUnitOfWorkFactory(Log())}),
        elevation_sink=sink,
    )


@pytest.fixture
def ambient_bob() -> Iterator[None]:
    with acting_as(BOB):
        yield


def _child_call(executor: UseCaseExecutor, child: Run, identity: Identity | None) -> Body:
    async def call() -> Any:
        return await executor.execute(child, identity=identity)

    return call


def _invoking_as(executor: UseCaseExecutor, identity: Identity) -> Body:
    invoker = AppInvoker(
        cast(UseCaseFactory, _Factory()), executor, cast(UseCaseRegistry, None), identity=identity
    )

    async def call() -> object:
        return await invoker.invoke(Child, params=None, payload=None)

    return call


def _catching(call: Body) -> Parent:
    async def body() -> BaseException | None:
        return await _caught(call)

    return Parent(body)


async def _raise_runtime() -> None:
    raise RuntimeError("boom")


async def _raise_cancelled() -> None:
    raise asyncio.CancelledError


async def _raise_interrupted() -> None:
    raise Interrupted


class TestAmbientBinding:
    """The transport's caller acts again once an execution as another ends, however it ends."""

    @pytest.mark.usefixtures("ambient_bob")
    @pytest.mark.parametrize(
        ("body", "ends"),
        [
            (_whoami, nullcontext),
            (_raise_runtime, lambda: pytest.raises(RuntimeError)),
            (_raise_cancelled, lambda: pytest.raises(asyncio.CancelledError)),
            (_raise_interrupted, lambda: pytest.raises(Interrupted)),
        ],
        ids=["success", "exception", "cancellation", "interruption"],
    )
    async def test_the_transport_caller_is_back_when_the_execution_ends(
        self,
        executor: UseCaseExecutor,
        body: Body,
        ends: Callable[[], AbstractContextManager[object]],
    ) -> None:
        with ends():
            await executor.execute(Run(body), identity=ANA)

        assert current_caller() is BOB


class TestNestedIdentity:
    """A nested execution never joins a unit of work as another identity."""

    async def test_a_nested_execution_joining_as_the_same_identity_is_allowed(
        self,
        executor: UseCaseExecutor,
    ) -> None:
        parent = Parent(_child_call(executor, Child(_whoami), ANA))

        assert await executor.execute(parent, identity=ANA) == ANA

    @pytest.mark.parametrize("child_type", [Child, ReadChild], ids=["write", "read-only"])
    async def test_a_nested_execution_joining_as_another_identity_is_refused(
        self, executor: UseCaseExecutor, child_type: type[Run]
    ) -> None:
        call = _child_call(executor, child_type(_whoami), BOB)

        async def body() -> tuple[BaseException | None, Identity]:
            return await _caught(call), current_identity()

        refused, after = await executor.execute(Parent(body), identity=ANA)

        assert isinstance(refused, NestedIdentityMismatch)
        assert REFUSED_JOIN in refused.message
        assert after == ANA

    async def test_a_refused_nesting_is_logged_with_the_use_cases_only(
        self, executor: UseCaseExecutor, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The refusal names no identity; the switch before it is logged by subject (T09a)."""
        parent = _catching(_child_call(executor, Child(_whoami), BOB))

        await executor.execute(parent, identity=ANA)

        log = CapturedLog(caplog)
        assert log.exception_types(UseCaseEvent.FAILED) == [NestedIdentityMismatch]
        assert all(BOB.subject not in text for text in log.rendered(UseCaseEvent.FAILED))

    async def test_changing_the_ambient_identity_mid_execution_does_not_unlock_a_join(
        self,
        executor: UseCaseExecutor,
    ) -> None:
        """No way to join ana's unit of work as bob: neither a silent switch nor an explicit one.

        The silent switch (``set_identity`` inside the work) is refused outright,
        and changes nothing: the child given no identity joins as ana. The
        explicit switch to bob is refused at the join.
        """
        inheriting = _child_call(executor, Child(_whoami), None)
        as_bob = _child_call(executor, Child(_whoami), BOB)

        async def body() -> tuple[bool, Identity | None, object, BaseException | None]:
            try:
                set_identity(BOB)
            except IdentityFixed:
                silent_refused = True
            else:
                silent_refused = False
            return silent_refused, current_caller(), await inheriting(), await _caught(as_bob)

        silent_refused, caller, joined_as, refused = await executor.execute(
            Parent(body), identity=ANA
        )

        assert silent_refused
        assert caller is ANA
        assert joined_as is ANA
        assert isinstance(refused, NestedIdentityMismatch)

    async def test_invoking_as_another_identity_from_inside_a_use_case_is_refused(
        self,
        executor: UseCaseExecutor,
    ) -> None:
        refused = await executor.execute(_catching(_invoking_as(executor, BOB)), identity=ANA)

        assert isinstance(refused, NestedIdentityMismatch)

    async def test_joining_a_hand_opened_unit_of_work_as_another_identity_is_refused(
        self,
        executor: UseCaseExecutor,
    ) -> None:
        child = Child(_whoami)
        coordinator = OrderedCommits({DEFAULT_STORE: StubUnitOfWorkFactory(Log())})

        async with InvocationScope.open(coordinator):
            with pytest.raises(NestedIdentityMismatch, match=REFUSED_JOIN):
                await executor.execute(child, identity=ANA)

    async def test_a_read_only_execution_may_run_a_read_only_one_as_another_identity(
        self,
        executor: UseCaseExecutor,
    ) -> None:
        """Its scope enlists no store, so the child's reads carry the child's identity."""
        parent = ReadParent(_child_call(executor, ReadChild(_whoami), BOB))

        assert await executor.execute(parent, identity=ANA) == BOB

    @pytest.mark.parametrize(
        "call",
        [
            lambda executor: _child_call(executor, Child(_whoami), ANA),
            lambda executor: _child_call(executor, Child(_whoami), BOB),
            lambda executor: _invoking_as(executor, BOB),
        ],
        ids=["same-identity", "another-identity", "invoker"],
    )
    async def test_a_writing_execution_under_a_read_only_one_is_refused_whatever_its_identity(
        self, executor: UseCaseExecutor, call: Callable[[UseCaseExecutor], Body]
    ) -> None:
        parent = ReadParent(call(executor))

        with pytest.raises(UndeclaredStoreWrite, match="the enclosing execution is read-only"):
            await executor.execute(parent, identity=ANA)

    async def test_a_per_call_read_from_a_gather_child_may_use_another_identity(
        self,
        executor: UseCaseExecutor,
    ) -> None:
        call = _child_call(executor, ReadChild(_whoami), BOB)

        async def body() -> list[Identity]:
            return list(await asyncio.gather(call()))

        assert await executor.execute(Parent(body), identity=ANA) == [BOB]


class TestNestedElevation:
    """No execution nests under one that elevated a scope."""

    @staticmethod
    def _elevating_then(elevate: Body, call: Body) -> Parent:
        async def body() -> BaseException | None:
            await elevate()
            return await _caught(call)

        return Parent(body)

    async def test_a_nested_execution_after_elevating_is_refused(
        self, editor_scope: ElevableScope, executor: UseCaseExecutor
    ) -> None:
        elevate = partial(editor_scope.elevate, DECISION, at=BOUNDARY, catalog=CATALOG)
        parent = self._elevating_then(elevate, _child_call(executor, Child(_whoami), None))

        refused = await executor.execute(parent)

        assert isinstance(refused, NestedElevation)
        assert "Child cannot run inside an execution that elevated editor" in refused.message

    async def test_an_inline_job_run_after_elevating_is_refused(
        self, editor_scope: ElevableScope, executor: UseCaseExecutor
    ) -> None:
        jobs = InlineServiceFixture(cast(UseCaseFactory, _Factory()), executor)

        async def call() -> Identity:
            return await jobs.run(WhoAmIJob)

        elevate = partial(editor_scope.elevate, DECISION, at=BOUNDARY, catalog=CATALOG)
        refused = await executor.execute(self._elevating_then(elevate, call))

        assert isinstance(refused, NestedElevation)

    async def test_a_task_created_before_elevating_is_refused_a_nested_execution(
        self,
        editor_scope: ElevableScope,
        executor: UseCaseExecutor,
    ) -> None:
        call = _child_call(executor, ReadChild(_whoami), None)
        elevated = asyncio.Event()

        async def later() -> BaseException | None:
            await elevated.wait()
            return await _caught(call)

        async def body() -> BaseException | None:
            task = asyncio.create_task(later())
            await editor_scope.elevate(DECISION, at=BOUNDARY, catalog=CATALOG)
            elevated.set()
            return await task

        refused = await executor.execute(Parent(body))

        assert isinstance(refused, NestedElevation)

    async def test_a_nested_execution_may_elevate_itself_and_the_flag_ends_with_it(
        self, editor_scope: ElevableScope, executor: UseCaseExecutor, sink: FakeSink
    ) -> None:
        async def elevating() -> frozenset[str]:
            await editor_scope.elevate(DECISION, at=BOUNDARY, catalog=CATALOG)
            return ElevationFrame.active_scopes()

        call = _child_call(executor, Child(elevating), None)

        async def body() -> tuple[frozenset[str], frozenset[str]]:
            return await call(), ElevationFrame.active_scopes()

        inner, after = await executor.execute(Parent(body))

        assert (inner, after, sink.cleared_batches) == ({"editor"}, frozenset(), [{"editor"}])

    @pytest.mark.parametrize("nested", [True, False], ids=["nested", "top-level"])
    async def test_a_read_only_execution_cannot_elevate(
        self, editor_scope: ElevableScope, executor: UseCaseExecutor, sink: FakeSink, nested: bool
    ) -> None:
        read_only = ReadChild(partial(editor_scope.elevate, DECISION, at=BOUNDARY, catalog=CATALOG))
        run = Parent(_child_call(executor, read_only, None)) if nested else read_only

        with pytest.raises(ReadOnlyElevation, match="'editor'"):
            await executor.execute(run)

        assert sink.flagged == []
