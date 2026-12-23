"""Nothing binds once the graph is analysed, and start-up builds against the kernel's own."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from loom.composition import Runtime
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.executor import UseCaseExecutor
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.registry import UseCaseRegistry
from loom.testing import make
from tests.unit.composition.phases import paths
from tests.unit.composition.phases.conftest import CapturedContainer, Overridden, RecordingRuntime


class AcmeKernelUser:
    """An ``APPLICATION`` service that takes the kernel's collaborators when it is built."""

    def __init__(
        self, executor: UseCaseExecutor, invoker: ApplicationInvoker, registry: UseCaseRegistry
    ) -> None:
        self.executor = executor
        self.invoker = invoker
        self.registry = registry

    @classmethod
    def install(cls, container: LoomContainer) -> None:
        container.register(cls, cls, scope=Scope.APPLICATION)


class TestRegistrationResults:
    @pytest.mark.parametrize("name", list(paths.COMPOSED), ids=list(paths.COMPOSED))
    def test_nothing_binds_once_the_graph_is_analysed(
        self,
        name: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        captured_container: CapturedContainer,
        registration_snapshot: Callable[[Runtime[object]], RecordingRuntime],
    ) -> None:
        composition = make(
            paths.Composition,
            overrides=(captured_container.install,),
            wrap_runtime=(registration_snapshot,),
        )

        container = paths.COMPOSED[name](composition, tmp_path, monkeypatch)

        (registered,) = captured_container.containers
        assert container is registered
        bound = captured_container.bindings
        after = container.bindings()
        assert after.keys() == bound.keys()
        assert all(after[key] is binding for key, binding in bound.items())

    def test_an_application_service_built_at_start_up_gets_the_kernels_collaborators(
        self,
        overridden: Overridden,
    ) -> None:
        kernel = overridden(modules=(AcmeKernelUser.install,)).kernel

        user = kernel.container.resolve(AcmeKernelUser)
        assert user.executor is kernel.executor
        assert user.invoker is kernel.invoker
        assert user.registry is kernel.registry
