"""Tests for execution observer wiring in the kernel and HTTP runtime."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

from loom.core.bootstrap import create_kernel
from loom.core.engine.events import EventKind, ExecutionEvent
from loom.core.engine.execution_observer import ExecutionObserver
from loom.core.engine.executor import UseCaseExecutor
from loom.core.use_case.use_case import UseCase

if TYPE_CHECKING:
    from loom.rest.model import RestInterface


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


class TestHttpRuntimeWiresExecutionObserver:
    def test_executor_receives_execution_observer(
        self, observer_interface: type[RestInterface[Any]]
    ) -> None:
        from loom.testing.http_harness import HttpTestHarness

        class Observer:
            def __init__(self) -> None:
                self.kinds: list[EventKind] = []

            def on_event(self, event: ExecutionEvent) -> None:
                self.kinds.append(event.kind)

        observer = Observer()
        client = HttpTestHarness().build_app(
            interfaces=[observer_interface], execution_observer=observer
        )

        response = client.get("/test/")

        assert response.status_code == 200
        assert observer.kinds[-2:] == [EventKind.EXEC_START, EventKind.EXEC_DONE]

    def test_reuses_registered_executor_when_present(
        self, observer_interface: type[RestInterface[Any]]
    ) -> None:
        from loom.http.fastapi.runtime import CompiledApi
        from loom.rest.selection import RouteSources

        kernel = create_kernel(config=object(), use_cases=[_SimpleUseCase])
        shared_executor = kernel.container.resolve(UseCaseExecutor)

        routes = RouteSources.from_interfaces(python=[observer_interface]).select_routes()

        app = CompiledApi.from_kernel(kernel, routes, authenticates=False).mount_fastapi()

        assert app is not None
        assert kernel.container.resolve(UseCaseExecutor) is shared_executor
