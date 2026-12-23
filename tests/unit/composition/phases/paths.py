"""Each start-up path, composing the same components.

A path takes a :class:`Composition` and returns the container it built. The
composed paths discover their components from one manifest module placed in
``sys.modules``; the HTTP harness serves the composition's interfaces over a
fake repository; the standalone ones take the use cases and modules directly.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from importlib.util import find_spec
from pathlib import Path
from typing import Any, cast

import pytest

from loom.composition import AppConfig, Application, Project, Recipe
from loom.composition.recipe import Runtime
from loom.core.bootstrap import Kernel
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.engine.execution_observer import ExecutionObserver, FanOutExecutionObserver
from loom.core.environment import Environment
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import make
from loom.testing.in_memory import InMemoryRepository
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import composition_project
from tests.helpers.extras import without_extra
from tests.helpers.jobs import BROKER
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
from tests.helpers.lambda_services import lambda_service
from tests.helpers.package_writer import ScannedPackages
from tests.unit.composition.phases.components import (
    AcmeInterface,
    AcmeJob,
    AcmePing,
    AcmeRecord,
)

if find_spec("fastapi") is not None:
    from loom.http.fastapi import runtime as fastapi_runtime
    from loom.testing import http_harness
else:
    fastapi_runtime = None
    http_harness = None

if find_spec("celery") is not None:
    from loom.celery import runtime as celery_runtime
else:
    celery_runtime = None

SQLITE = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///:memory:"}
_WORKER = "worker"
_EVENTS = "events"
_SYSTEM = {"subject": "svc:acme"}

Module = Callable[[LoomContainer], None]


@dataclass(frozen=True)
class Composition:
    """What a path composes: the manifest's components, caller modules and configuration.

    Attributes:
        models: ``MODELS`` of the manifest.
        use_cases: ``USE_CASES`` of the manifest; the standalone paths compile them.
        jobs: ``JOBS`` of the manifest.
        interfaces: ``INTERFACES`` of the manifest; the ones the harness serves.
        modules: Caller DI modules.
        config: Merged over the path's own document, section by section.
        environment: Environment the application composes in.
    """

    models: tuple[type[Any], ...] = (AcmeRecord,)
    use_cases: tuple[type[Any], ...] = (AcmePing,)
    jobs: tuple[type[Any], ...] = (AcmeJob,)
    interfaces: tuple[type[Any], ...] = (AcmeInterface,)
    overrides: tuple[Module, ...] = ()
    config: Mapping[str, Any] = field(default_factory=dict)
    environment: Environment = Environment.TEST

    observers: tuple[ExecutionObserver, ...] = ()
    wrap_runtime: tuple[Callable[[Runtime[object]], Runtime[object]], ...] = ()

    def fastapi(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        if fastapi_runtime is None:
            pytest.skip("FastAPI is required")
        runtime = fastapi_runtime.FastAPIRuntime()
        return self._composed({}, None, runtime, tmp_path, monkeypatch)

    def lambda_http(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        pytest.importorskip("mangum")
        return self._composed({}, None, LambdaRuntime(), tmp_path, monkeypatch)

    def lambda_jobs(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        document = {
            **jobs_queue(),
            "services": {_WORKER: lambda_service(jobs_trigger(), stores=self._stores)},
        }
        return self._composed(document, _WORKER, LambdaRuntime(), tmp_path, monkeypatch)

    def lambda_events(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        trigger = {"source": "eventbridge", "job": AcmeJob.__qualname__, "identity": _SYSTEM}
        document = {"services": {_EVENTS: lambda_service(trigger, stores=self._stores)}}
        return self._composed(document, _EVENTS, LambdaRuntime(), tmp_path, monkeypatch)

    def celery(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        if celery_runtime is None:
            pytest.skip("Celery is required")
        runtime = celery_runtime.CeleryRuntime()
        document = {"app": {"job_service": "celery"}, "celery": BROKER}
        return self._composed(document, None, runtime, tmp_path, monkeypatch)

    def harness(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        """Serve the composition's interfaces over a fake repository."""
        del tmp_path, monkeypatch
        if http_harness is None:
            pytest.skip("FastAPI is required")
        built = http_harness.HttpTestHarness()
        built.inject_repo(AcmeRecord, InMemoryRepository(AcmeRecord))
        with CallCounter(Project.compose.__code__) as calls:
            built.build_app(
                interfaces=self.interfaces,
                execution_observer=FanOutExecutionObserver.combine(None, self.observers),
            )
        assert len(calls.receivers) == 1
        return built.application.kernel.container

    def standalone_kernel(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LoomContainer:
        del tmp_path, monkeypatch
        kernel = Kernel.create(
            config=make(AppConfig, name="acme"),
            use_cases=self.use_cases,
            modules=self.overrides,
            environment=self.environment,
            execution_observer=FanOutExecutionObserver.combine(None, self.observers),
        )
        return kernel.container

    @property
    def _stores(self) -> list[str]:
        """Every store the composition declares, so a service opens what the other paths do."""
        declared = {"default", *self.config.get("stores", {})}
        return sorted(declared - {"settings"})

    def _composed(
        self,
        document: dict[str, Any],
        entry: str | None,
        adapter: Runtime[object],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> LoomContainer:
        classes = (*self.models, *self.use_cases, *self.jobs, *self.interfaces)
        scan = ScannedPackages(monkeypatch)
        packages = [
            scan(*(cls for cls in classes if cls.__module__ == module))
            for module in dict.fromkeys(cls.__module__ for cls in classes)
        ]
        base = {
            "app": {"name": "acme", "entry": entry, "job_service": "inline", "packages": packages},
            "stores": {"default": SQLITE, "settings": {"cursors": {"signing": "ephemeral"}}},
        }
        written = _merged(_merged(base, document), self.config)
        project = composition_project(
            ConfigContext.from_dict(written),
            environment=self.environment,
            code_path=tmp_path,
            config_root=tmp_path,
        )
        runtime: Runtime[object] = _OverridesAdapter(adapter, self.overrides, self.observers)
        for wrap in self.wrap_runtime:
            runtime = wrap(runtime)
        return project.compose(runtime).kernel.container

    def refusal(
        self,
        paths: Mapping[str, StartupPath],
        path: str,
        tmp_path: Path,
        hidden_modules: tuple[str, ...] = (),
    ) -> BaseException:
        """What *path* raises with *hidden_modules* unavailable."""
        directory = tmp_path / path
        directory.mkdir()
        with pytest.MonkeyPatch.context() as monkeypatch:
            without_extra(monkeypatch, hidden_modules, ())
            try:
                paths[path](self, directory, monkeypatch)
            except Exception as error:  # noqa: BLE001 - the refusal is what the caller records
                return error
        pytest.fail(f"{path} composed without refusing")


StartupPath = Callable[[Composition, Path, pytest.MonkeyPatch], LoomContainer]


class _OverridesAdapter:
    def __init__(
        self,
        adapter: Runtime[object],
        overrides: tuple[Module, ...],
        observers: tuple[ExecutionObserver, ...],
    ) -> None:
        self._adapter = adapter
        self._overrides = overrides
        self._observers = observers

    def recipe(self, project: Project) -> Recipe:
        recipe = self._adapter.recipe(project)
        return replace(
            recipe,
            overrides=(*recipe.overrides, *self._overrides),
            execution_observer=FanOutExecutionObserver.combine(
                recipe.execution_observer, self._observers
            ),
        )

    def mount(self, application: Application) -> object:
        return self._adapter.mount(application)


def _merged(base: Mapping[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in over.items():
        current = merged.get(key)
        if isinstance(current, Mapping) and isinstance(value, Mapping):
            merged[key] = _merged(cast(Mapping[str, Any], current), cast(Mapping[str, Any], value))
        else:
            merged[key] = value
    return merged


COMPOSED: dict[str, StartupPath] = {
    "fastapi": Composition.fastapi,
    "lambda_http": Composition.lambda_http,
    "lambda_jobs": Composition.lambda_jobs,
    "lambda_events": Composition.lambda_events,
    "celery": Composition.celery,
}
"""The paths through ``Project.compose``, by name."""

STANDALONE: dict[str, StartupPath] = {
    "kernel_create": Composition.standalone_kernel,
}
"""The paths calling the kernel directly, by name."""

HTTP = ("fastapi", "lambda_http")
"""The paths serving HTTP, where some refusals read differently: see each variant."""
