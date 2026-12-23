"""The registration phase binds in one fixed order and compiles each use case once.

The order: the seed keys, the caller's modules, the recipe's overrides, each
store's repositories, the framework's keys. The use cases compile inside the
kernel's construction, among the framework's keys, never in a second pass;
a job compiles there too, right after the use cases.
"""

from __future__ import annotations

from collections import Counter
from itertools import groupby
from operator import itemgetter
from pathlib import Path

import pytest

from loom.composition import AppConfig, Project
from loom.core.cache.calls import CachedCalls
from loom.core.di.container import BindingKey, LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.events import EventKind, ExecutionEvent
from loom.core.engine.executor import UseCaseExecutor
from loom.core.environment import Environment
from loom.core.job.service import JobService
from loom.core.observability.observability import Observability
from loom.core.stores.catalog import StoreCatalog
from loom.core.stores.repository.capabilities import Creatable
from loom.core.stores.repository.registry import RepositoryToken
from loom.core.stores.sql import SqlQueryService
from loom.core.use_case.factory import UseCaseFactory
from loom.testing import make
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import Serving
from tests.helpers.jobs import RecordingExecutionObserver
from tests.unit.composition.phases import paths
from tests.unit.composition.phases.components import (
    FAKE_JOBS,
    FAKE_RECORDS,
    AcmeJob,
    AcmePing,
    AcmeRecord,
    overrides_repository_and_jobs,
)
from tests.unit.composition.phases.conftest import RecordingRuntime

Event = tuple[str, object]


class AcmeModuleService:
    """Bound by the caller's module."""

    @classmethod
    def install(cls, container: LoomContainer) -> None:
        container.register(cls, cls, scope=Scope.APPLICATION)


_REPOSITORY = make(RepositoryToken, model=AcmeRecord)


_STEPS: dict[Event, str] = {
    ("bind", AppConfig): "seed",
    ("bind", Environment): "seed",
    ("bind", Observability): "seed",
    ("bind", StoreCatalog): "seed",
    ("bind", AcmeModuleService): "module",
    ("bind", _REPOSITORY): "override",
    ("bind", Creatable[AcmeRecord]): "repositories",
    ("bind", CachedCalls): "framework",
    ("compile", AcmePing.__qualname__): "compile",
    ("bind", UseCaseFactory): "framework",
    ("bind", UseCaseExecutor): "framework",
    ("bind", SqlQueryService): "framework",
    ("compile", AcmeJob.__qualname__): "jobs",
}


class RegistrationOrder:
    """Observe override bindings and the order of compilation among container binds."""

    def __init__(self) -> None:
        self.binds = CallCounter(LoomContainer._bind.__code__, argument="interface")  # noqa: SLF001
        self.compilations: list[tuple[int, ExecutionEvent]] = []
        self.before: dict[BindingKey, object] = {}
        self.after: dict[BindingKey, object] = {}

    def install(self, container: LoomContainer) -> None:
        self.before = dict(container.bindings())
        overrides_repository_and_jobs(container)
        self.after = dict(container.bindings())

    def on_event(self, event: ExecutionEvent) -> None:
        self.compilations.append((len(self.binds.receivers) - 1, event))

    def steps(self) -> list[str]:
        binds = [(index, ("bind", key)) for index, key in enumerate(self.binds.receivers)]
        compiles = [
            (index, ("compile", event.use_case_name))
            for index, event in self.compilations
            if event.kind is EventKind.COMPILE_START
        ]
        ordered = sorted([*binds, *compiles], key=itemgetter(0))
        return [
            step for step, _ in groupby(_STEPS[event] for _, event in ordered if event in _STEPS)
        ]


class TestRegistrationOrder:
    def test_registration_binds_in_the_fixed_order(self, project: Project) -> None:
        order = RegistrationOrder()
        serving = Serving(
            AcmeRecord,
            use_cases=(AcmePing,),
            jobs=(AcmeJob,),
            overrides=(AcmeModuleService.install, order.install),
        )

        with order.binds:
            container = project.compose(
                RecordingRuntime(serving, [], observers=(order,))
            ).kernel.container

        assert order.steps() == [
            "seed",
            "module",
            "override",
            "repositories",
            "framework",
            "compile",
            "jobs",
            "framework",
        ]
        assert order.before.keys().isdisjoint((_REPOSITORY, JobService))
        assert container.bindings()[_REPOSITORY] is order.after[_REPOSITORY]
        assert container.bindings()[JobService] is order.after[JobService]
        assert container.resolve_repo(AcmeRecord) is FAKE_RECORDS
        assert container.resolve(JobService) is FAKE_JOBS
        assert order.binds.receivers.count(_REPOSITORY) == 1
        assert order.binds.receivers.count(JobService) == 1

    @pytest.mark.parametrize("name", list(paths.COMPOSED), ids=list(paths.COMPOSED))
    def test_each_use_case_and_job_compiles_once(
        self, name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        observer = RecordingExecutionObserver()

        paths.COMPOSED[name](make(paths.Composition, observers=(observer,)), tmp_path, monkeypatch)

        compiled = Counter(
            event.use_case_name
            for event in observer.events
            if event.kind is EventKind.COMPILE_START
        )
        assert compiled["AcmePing"] == 1
        assert set(compiled.values()) == {1}
