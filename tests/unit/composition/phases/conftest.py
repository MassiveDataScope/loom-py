"""Fixtures of the characterisation: the executors a path builds, and an in-memory composition."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, fields, replace
from importlib.metadata import EntryPoint

import pytest
from aiocache import caches

from loom.composition import Application, Project, Recipe
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.di.graph import DependencyGraph, GraphAnalysis
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP
from loom.core.stores.repository import Listable
from loom.testing.overrides import Override
from tests.helpers.composition import Serving, composition_project
from tests.unit.composition.phases import components
from tests.unit.composition.phases.components import AcmeJob, AcmePing, AcmeRecord
from tests.unit.composition.phases.paths import SQLITE

__all__ = ["overridden"]

Module = Callable[[LoomContainer], None]


class ListingRepository(Listable[AcmeRecord]):
    """A listing port double used only to observe wiring."""


@dataclass(frozen=True, kw_only=True)
class RecordingRecipe(Recipe):
    analyses: list[GraphAnalysis]

    def analysed(self, graph: DependencyGraph) -> GraphAnalysis:
        analysis = super().analysed(graph)
        self.analyses.append(analysis)
        return analysis


class RecordingRuntime:
    def __init__(self, runtime: Serving, analyses: list[GraphAnalysis]) -> None:
        self._runtime = runtime
        self._analyses = analyses

    def recipe(self, project: Project) -> Recipe:
        recipe = self._runtime.recipe(project)
        return RecordingRecipe(
            analyses=self._analyses,
            **{field.name: getattr(recipe, field.name) for field in fields(recipe)},
        )

    def mount(self, application: Application) -> Application:
        return self._runtime.mount(application)


@pytest.fixture
def analyses() -> list[GraphAnalysis]:
    return []


@pytest.fixture
def recording_runtime(analyses: list[GraphAnalysis]) -> Callable[[Serving], RecordingRuntime]:
    def observe(runtime: Serving) -> RecordingRuntime:
        return RecordingRuntime(runtime, analyses)

    return observe


@pytest.fixture
def binds() -> Callable[[type, type], Module]:
    def binding(key: type, provider: type) -> Module:
        def install(container: LoomContainer) -> None:
            container.register(key, provider)

        return install

    return binding


@pytest.fixture
def listing_repository() -> Listable[AcmeRecord]:
    return ListingRepository()


@pytest.fixture
def project_without_store() -> Project:
    return composition_project(
        ConfigContext.from_dict(
            {
                "app": {"name": "acme", "job_service": "inline"},
                "stores": {"default": {"backend": "none"}},
            }
        )
    )


@pytest.fixture(params=[False, True], ids=["missing", "independent"])
def unserved_repository(request: pytest.FixtureRequest) -> tuple[Module, ...]:
    def install(container: LoomContainer) -> None:
        container.register_instance(object, object())
        container.register_repo(AcmeRecord, object)

    independent = Override.instance(Listable[AcmeRecord], object())
    return (install, independent.install) if request.param else (install,)


@pytest.fixture
def project() -> Project:
    """An in-memory source: the ``acme`` application over SQLite, jobs inline."""
    return composition_project(
        ConfigContext.from_dict(
            {
                "app": {"name": "acme", "job_service": "inline"},
                "stores": {"default": SQLITE, "settings": {"cursors": {"signing": "ephemeral"}}},
            }
        )
    )


_FAILING_REPOSITORIES = EntryPoint(
    "sqlalchemy", f"{components.__name__}:FailingRepositoryStorePlugin", PLUGIN_ENTRY_POINT_GROUP
)
_FAILING_CACHE = {
    "cache": {
        "aiocache_config": {"default": {"cache": f"{components.__name__}.FailingCacheBackend"}}
    }
}


@pytest.fixture(
    params=[
        ((components.raises_at_registration,), (), {}, "failed in raises_at_registration"),
        ((), (_FAILING_REPOSITORIES,), {}, "failed"),
        ((), (), _FAILING_CACHE, "failed"),
    ],
    ids=["override", "repository-module", "cache-module"],
)
def registration_failure(
    request: pytest.FixtureRequest, project: Project, monkeypatch: pytest.MonkeyPatch
) -> tuple[Project, Serving, str]:
    """Compose the same app with the named source of a registration failure."""
    overrides, entries, sections, message = request.param
    monkeypatch.setattr(caches, "_config", caches.get_config())
    monkeypatch.setattr(caches, "_caches", {})
    source = replace(
        project,
        config=ConfigContext.from_dict({**project.config.document(), **sections}),
        installed=project.installed.with_entries(*entries),
    )
    runtime = Serving(AcmeRecord, use_cases=(AcmePing,), jobs=(AcmeJob,), overrides=overrides)
    return source, runtime, message


@pytest.fixture
def overridden(project: Project) -> Callable[..., Application]:
    """Compose ``AcmeRecord``, ``AcmePing`` and ``AcmeJob`` over SQLite with these overrides."""

    def compose(*overrides: Module, modules: Sequence[Module] = ()) -> Application:
        adapter = Serving(
            AcmeRecord,
            use_cases=(AcmePing,),
            jobs=(AcmeJob,),
            overrides=(*modules, *overrides),
        )
        return project.compose(adapter)

    return compose
