"""Tests for execution observer wiring in the kernel and HTTP runtime."""

from __future__ import annotations

from typing import Any, cast
from unittest.mock import MagicMock

from loom.composition.application import Application
from loom.core.bootstrap import create_kernel
from loom.core.engine.events import EventKind, ExecutionEvent
from loom.core.engine.execution_observer import ExecutionObserver
from loom.core.engine.executor import UseCaseExecutor
from loom.core.model import LoomStruct
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import HttpTestHarness, make


class _Model(LoomStruct):
    id: int


class _SimpleUseCase(UseCase[Any, None]):
    async def execute(self) -> None:
        return None


class TestKernelCarriesExecutionObserver:
    def test_metrics_none_by_default(self) -> None:
        result = create_kernel(config=object(), use_cases=[_SimpleUseCase])
        assert result.execution_observer is None

    def test_metrics_stored_when_provided(self) -> None:
        adapter = MagicMock(spec=ExecutionObserver)
        result = create_kernel(
            config=object(),
            use_cases=[_SimpleUseCase],
            execution_observer=adapter,
        )
        assert result.execution_observer is adapter


class _Interface(RestInterface[_Model]):
    prefix = "/test"
    routes = (make(RestRoute, use_case=_SimpleUseCase, method="GET", path="/"),)


class TestHttpRuntimeWiresExecutionObserver:
    async def test_executor_receives_execution_observer(self) -> None:
        class Observer:
            def __init__(self) -> None:
                self.kinds: list[EventKind] = []

            def on_event(self, event: ExecutionEvent) -> None:
                self.kinds.append(event.kind)

        observer = Observer()
        harness = HttpTestHarness()
        client = harness.build_app(interfaces=[_Interface], execution_observer=observer)
        kernel = cast(Application, harness.application).kernel

        executor = kernel.container.resolve(UseCaseExecutor)
        await executor.execute(_SimpleUseCase())
        assert observer.kinds[-2:] == [EventKind.EXEC_START, EventKind.EXEC_DONE]
        assert client.app is not None

    def test_reuses_registered_executor_when_present(self) -> None:
        harness = HttpTestHarness()
        client = harness.build_app(interfaces=[_Interface])
        kernel = cast(Application, harness.application).kernel

        assert client.app is not None
        assert kernel.container.resolve(UseCaseExecutor) is kernel.executor
