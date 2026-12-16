"""Fixtures of the characterisation: the executors a path builds, and an in-memory composition."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, fields, replace
from functools import partial
from importlib.metadata import EntryPoint

import pytest
from aiocache import caches

from loom.composition import Application, Project, Recipe, Runtime
from loom.composition._reserved import reserved_keys
from loom.composition.errors import ReservedBindingError
from loom.core.bootstrap.kernel import ContainerRecipe
from loom.core.config import ConfigContext
from loom.core.di.container import BindingKey, LoomContainer
from loom.core.di.graph import DependencyGraph, GraphAnalysis
from loom.core.di.scope import Scope
from loom.core.discovery.base import AppComponents
from loom.core.engine.execution_observer import ExecutionObserver, FanOutExecutionObserver
from loom.core.logger.identity import LogRuntime
from loom.core.model import BaseModel
from loom.core.model.privilege import READ_WRITE
from loom.core.model.scoped import ScopeColumn, ScopedTable, ScopedTables
from loom.core.observability.observability import Observability
from loom.core.stores import SERVER_PROFILE, StorePluginContext, StoreWiring
from loom.core.stores.catalog import DEFAULT_STORE, PLUGIN_ENTRY_POINT_GROUP
from loom.core.stores.repository import CursorCodec, Listable
from loom.core.stores.sql import SqlQueryService
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.testing import make
from loom.testing.overrides import Override
from tests.helpers.composition import Serving, composition_project
from tests.helpers.elevation import Product
from tests.helpers.installed import LoadedEntryPoint
from tests.unit.composition.phases import components
from tests.unit.composition.phases.components import AcmeJob, AcmePing, AcmeRecord
from tests.unit.composition.phases.paths import SQLITE

__all__ = ["overridden"]

Module = Callable[[LoomContainer], None]


class ListingRepository(Listable[AcmeRecord]):
    """A listing port double used only to observe wiring."""


class CapturedContainer:
    """Keep the container passed to the override and its bindings at analysis."""

    def __init__(self) -> None:
        self.containers: list[LoomContainer] = []
        self.bindings: dict[BindingKey, object] = {}

    def install(self, container: LoomContainer) -> None:
        self.containers.append(container)

    def snapshot(self) -> None:
        if self.containers:
            self.bindings = dict(self.containers[-1].bindings())


@dataclass(frozen=True, kw_only=True)
class RecordingRecipe(Recipe):
    analyses: list[GraphAnalysis]
    captures: tuple[CapturedContainer, ...] = ()

    def analysed(self, graph: DependencyGraph) -> GraphAnalysis:
        for captured in self.captures:
            captured.snapshot()
        analysis = super().analysed(graph)
        self.analyses.append(analysis)
        return analysis


@dataclass(frozen=True, kw_only=True)
class IdentityAtStoresRecipe(Recipe):
    observability: Observability
    runtimes: list[LogRuntime]

    def build_cursor_codec(self, ctx: ConfigContext) -> CursorCodec:
        self.runtimes.append(self.observability.log_runtime)
        return super().build_cursor_codec(ctx)


class LambdaServing:
    """Serve the in-memory app as a Lambda, recording the log runtime while its stores build."""

    def __init__(self) -> None:
        self.runtimes: list[LogRuntime] = []

    def recipe(self, project: Project) -> Recipe:
        return IdentityAtStoresRecipe(
            profile=SERVER_PROFILE,
            discovered=make(AppComponents, models=(AcmeRecord,), use_cases=()),
            log_runtime=LogRuntime.LAMBDA,
            observability=project.observability,
            runtimes=self.runtimes,
        )

    def mount(self, application: Application) -> Application:
        return application


@pytest.fixture
def lambda_serving() -> LambdaServing:
    return LambdaServing()


class RecordingRuntime:
    def __init__(
        self,
        runtime: Runtime[object],
        analyses: list[GraphAnalysis],
        *,
        captures: tuple[CapturedContainer, ...] = (),
        observers: tuple[ExecutionObserver, ...] = (),
    ) -> None:
        self._runtime = runtime
        self._analyses = analyses
        self._captures = captures
        self._observers = observers

    def recipe(self, project: Project) -> Recipe:
        recipe = self._runtime.recipe(project)
        options = {field.name: getattr(recipe, field.name) for field in fields(Recipe)}
        options["execution_observer"] = FanOutExecutionObserver.combine(
            recipe.execution_observer, self._observers
        )
        return RecordingRecipe(analyses=self._analyses, captures=self._captures, **options)

    def mount(self, application: Application) -> object:
        return self._runtime.mount(application)


@pytest.fixture
def analyses() -> list[GraphAnalysis]:
    return []


@pytest.fixture
def recording_runtime(
    analyses: list[GraphAnalysis],
) -> Callable[[Runtime[object]], RecordingRuntime]:
    return partial(RecordingRuntime, analyses=analyses)


class Binding:
    def __init__(self, key: type, provider: type) -> None:
        self._key = key
        self._provider = provider

    def __call__(self, container: LoomContainer) -> None:
        container.register(self._key, self._provider)


@pytest.fixture
def binds() -> type[Binding]:
    return Binding


@pytest.fixture
def captured_container() -> CapturedContainer:
    return CapturedContainer()


@pytest.fixture
def registration_snapshot(
    captured_container: CapturedContainer,
) -> Callable[[Runtime[object]], RecordingRuntime]:
    return partial(RecordingRuntime, analyses=[], captures=(captured_container,))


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


class UnservedRepository:
    @staticmethod
    def install(container: LoomContainer) -> None:
        container.register_instance(object, object())
        container.register_repo(AcmeRecord, object)


@pytest.fixture(
    params=[(), (Override.instance(Listable[AcmeRecord], object()).install,)],
    ids=["missing", "independent"],
)
def unserved_repository(request: pytest.FixtureRequest) -> tuple[Module, ...]:
    return (UnservedRepository.install, *request.param)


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


class Overridden:
    """Compose the in-memory project with caller modules and overrides."""

    def __init__(self, project: Project) -> None:
        self._project = project

    def __call__(self, *overrides: Module, modules: Sequence[Module] = ()) -> Application:
        adapter = Serving(
            AcmeRecord,
            use_cases=(AcmePing,),
            jobs=(AcmeJob,),
            overrides=(*modules, *overrides),
        )
        return self._project.compose(adapter)


@pytest.fixture
def overridden(project: Project) -> Overridden:
    return Overridden(project)


@pytest.fixture
def empty_container() -> LoomContainer:
    return LoomContainer()


@pytest.fixture
def sql_bound(empty_container: LoomContainer) -> LoomContainer:
    empty_container.register(SqlQueryService, object, scope=Scope.APPLICATION)
    return empty_container


@pytest.fixture(params=["empty_container", "sql_bound"], ids=["added", "replaced"])
def container_before_sql_binding(request: pytest.FixtureRequest) -> LoomContainer:
    return request.getfixturevalue(request.param)


@pytest.fixture
def fill_with() -> Callable[[Module, LoomContainer], None]:
    reserved = reserved_keys((DEFAULT_STORE,))

    def fill(module: Module, container: LoomContainer) -> None:
        recipe = make(
            ContainerRecipe,
            seeds={},
            modules=(module,),
            reserved=reserved,
            error=ReservedBindingError.for_key,
        )
        with recipe.fill(container):
            pass

    return fill


class RecordingStoreElevation:
    """Record the elevation flags sent to an open store transaction."""

    def __init__(self) -> None:
        self.flags: list[str] = []

    def scoped_tables(self) -> ScopedTables:
        column = make(ScopeColumn, scope="editor", column="editor", on="write", elevable=True)
        table = make(
            ScopedTable, name="records", schema=None, scopes=(column,), privileges=READ_WRITE
        )
        return make(ScopedTables, tables=(table,))

    def in_transaction(self) -> bool:
        return True

    async def set_flag(self, scope: str) -> None:
        self.flags.append(scope)

    async def clear_flags(self, scopes: frozenset[str]) -> None:
        del scopes

    async def invalidate(self) -> None:
        pass


class ElevatingStorePlugin(SQLAlchemyStorePlugin):
    def __init__(self, elevation: RecordingStoreElevation) -> None:
        self._elevation = elevation

    def build(
        self, ctx: ConfigContext, models: Sequence[type[BaseModel]], context: StorePluginContext
    ) -> StoreWiring:
        return replace(super().build(ctx, models, context), elevation=self._elevation)


@pytest.fixture
def store_elevation() -> RecordingStoreElevation:
    return RecordingStoreElevation()


@pytest.fixture
def elevation_project(
    project: Project,
    store_elevation: RecordingStoreElevation,
    elevation_product: Product,
    project_with_authz: Callable[[Project, object], Project],
) -> Project:
    entry = LoadedEntryPoint(
        "sqlalchemy", PLUGIN_ENTRY_POINT_GROUP, partial(ElevatingStorePlugin, store_elevation)
    )
    return project_with_authz(
        replace(project, installed=project.installed.with_entries(entry)), elevation_product
    )
