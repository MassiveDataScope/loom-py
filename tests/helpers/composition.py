"""Pieces for tests that compose an application: a project on disk, its config, and its openings."""

from __future__ import annotations

import asyncio
import base64
import re
import secrets
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from functools import partialmethod
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Protocol, cast

import msgspec
import pytest
import yaml

from loom.composition import AppConfig, Application, Project, Recipe
from loom.core.config import ConfigContext, ConfigSection
from loom.core.di.container import LoomContainer
from loom.core.discovery.base import AppComponents
from loom.core.engine.executor import UseCaseExecutor
from loom.core.environment import Environment
from loom.core.job.service import JobService
from loom.core.model import BaseModel
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.resources import Resource, ResourceKind
from loom.core.stores import SERVER_PROFILE
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.uow.abc import UnitOfWorkFactory
from loom.testing.jobs import RecordingJobTransport
from tests.helpers.call_counts import CallCounter
from tests.helpers.installed import environment_entry_points

NO_DOCS: dict[str, Any] = {"docs_url": None, "redoc_url": None, "openapi_url": None}
"""An ``app.rest`` section publishing no schema and no docs, as a deployed API does."""

UNKNOWN_INTERFACE = "'MissingInterface': no discovered RestInterface"
"""What start-up says after ``<where> names `` of an http function listing ``MissingInterface``."""

AMBIGUOUS_INTERFACE = "'ItemInterface', which is ambiguous"
"""What start-up says after ``<where> names `` of an http function listing two ``ItemInterface``."""

MEMORY_BACKEND: dict[str, Any] = {"cache": "aiocache.SimpleMemoryCache"}
"""aiocache entry for a raw memory alias: no serializer, native increment."""

SERIALIZED_BACKEND: dict[str, Any] = {
    **MEMORY_BACKEND,
    "serializer": {"class": "loom.core.cache.serializer.MsgspecSerializer"},
}
"""aiocache entry for a memory alias that carries entity data, msgpack-encoded."""

SQLITE_STORE: dict[str, object] = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"}
"""An in-memory SQLite default store."""


def dynamodb_store(table: str) -> dict[str, object]:
    """A DynamoDB default store on a local endpoint, serving *table*."""
    return {
        "backend": "dynamodb",
        "region": "eu-west-1",
        "table": table,
        "url": "http://localhost:8000",
    }


def store_context(store: Mapping[str, object] | None = None, **sections: object) -> ConfigContext:
    """An application ``demo`` on the default store *store*, SQLite when ``None``."""
    return ConfigContext.from_dict(
        {
            "app": {"name": "demo"},
            "stores": {
                "default": dict(store or SQLITE_STORE),
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
            **sections,
        }
    )


@dataclass(frozen=True, slots=True)
class SignedCursors:
    """Cursors signed with a key kept in a file under ``secrets``, as a deployment keeps it.

    Args:
        key_file: The file holding the base64 signing key.
    """

    key_file: Path

    @property
    def settings(self) -> dict[str, Any]:
        """The ``stores.settings`` section, reading the key by its name."""
        keys = {"k1": "${secrets:cursor_k1}"}
        return {"cursors": {"signing": "signed", "current_key_id": "k1", "keys": keys}}

    @property
    def secrets(self) -> dict[str, Any]:
        """The ``secrets`` entry declaring where the key is kept."""
        return {"cursor_k1": {"file": str(self.key_file)}}


@pytest.fixture
def signed_cursors(tmp_path_factory: pytest.TempPathFactory) -> SignedCursors:
    """Cursors signed with a fresh key kept in a file."""
    key_file = tmp_path_factory.mktemp("cursor-key") / "k1"
    key_file.write_text(base64.b64encode(secrets.token_bytes(32)).decode(), encoding="utf-8")
    return SignedCursors(key_file)


_MODULE_PREFIX = "loom_config_fixture_app"
_NON_IDENTIFIER = re.compile(r"\W", re.ASCII)
_AUTOINCREMENT_ID_FIELD = "id: int = ColumnField(primary_key=True, autoincrement=True)"
UUID4_ID_FIELD = "id: str = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)"
"""Primary key a backend without sequences (Mongo) accepts."""
CACHED_RECORDS_PREFIX = "/cached-records"
"""Prefix of the auto-CRUD routes of the ``@cached`` fixture model."""


class ReadCounter:
    """Counts the reads the ``@cached`` fixture repository serves itself."""

    def __init__(self) -> None:
        self.calls = 0

    def record(self) -> None:
        self.calls += 1

    def reset(self) -> None:
        self.calls = 0


CACHED_READS = ReadCounter()
"""Shared by every generated fixture module; reset it before each test."""

_APP_SOURCE = '''\
"""Minimal discoverable app used by the create_app configuration tests."""

from __future__ import annotations

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.model.enums import ServerDefault
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class ConfigRecord(BaseModel):
    __tablename__ = "config_records_fixture"

    {id_field}
    name: str = ColumnField(length=50)


class ConfigPingUseCase(UseCase[ConfigRecord, str]):
    """About ``ConfigRecord`` (so discovery finds the model) but needs no repository."""

    def __init__(self) -> None:
        super().__init__()

    async def execute(self, **kwargs: Any) -> str:
        return "pong"


class ConfigPingInterface(RestInterface[str]):
    prefix = "{prefix}"
    routes = (RestRoute(use_case=ConfigPingUseCase, method="GET", path="{route_path}"),)
'''

_CACHED_MODEL_SOURCE = '''

from loom.core.cache import cached
from loom.core.stores.repository import RepositoryBuildContext, repository_for
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy import SQLAlchemyRepository, SessionManager
from tests.helpers.composition import CACHED_READS


class CachedRecord(BaseModel):
    __tablename__ = "cached_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


def _build_cached_record_repository(context: RepositoryBuildContext) -> Any:
    assert context.container is not None
    return CachedRecordRepository(
        context.container.resolve(SessionManager),
        CachedRecord,
        cursor_codec=context.container.resolve(CursorCodec),
    )


@cached
@repository_for(CachedRecord, builder=_build_cached_record_repository)
class CachedRecordRepository(SQLAlchemyRepository[CachedRecord, int]):
    """Counts every read that reaches the database."""

    async def get_by_id(self, obj_id: int, profile: str = "default") -> CachedRecord | None:
        CACHED_READS.record()
        return await super().get_by_id(obj_id, profile)


class CachedRecordInterface(RestInterface[CachedRecord]):
    prefix = "{cached_prefix}"
    auto = True
'''


def write_project(
    tmp_path: Path,
    *,
    rest: dict[str, Any] | None = None,
    sql: dict[str, Any] | None = None,
    observability: dict[str, Any] | None = None,
    settings: dict[str, Any] | None = None,
    store: Mapping[str, object] | None = SQLITE_STORE,
    cache: dict[str, Any] | None = None,
    identity: dict[str, Any] | None = None,
    prefix: str = "/ping",
    route_path: str = "/",
    id_field: str = _AUTOINCREMENT_ID_FIELD,
    with_cached_model: bool = False,
    source: str | None = None,
    sections: Mapping[str, Any] | None = None,
    packages: tuple[str, ...] = (),
) -> str:
    """Write the fixture module plus a YAML config and return the config path.

    The module name derives from *tmp_path* and its parent: the interpreter caches imports by
    name, so a shared name would serve the first test's routes to every later one.

    Args:
        tmp_path: Directory owning the generated project.
        rest: Contents of the ``app.rest`` section.
        sql: Contents of the ``sql`` section.
        observability: Contents of the ``observability`` section.
        settings: Contents of the ``stores.settings`` section, on top of an
            explicit ``cursors.signing: ephemeral``.
        store: Contents of the ``stores.default`` section; ``None`` omits it.
        cache: Contents of the ``cache`` section; ``None`` omits it.
        identity: Contents of the ``identity`` section; ``None`` omits it.
        prefix: Prefix of the generated REST interface.
        route_path: Path of its single route, relative to *prefix*.
        id_field: Source line declaring the fixture model's primary key.
        with_cached_model: Add a second model served by a ``@cached``
            SQLAlchemy repository that counts its reads in ``CACHED_READS``,
            with auto-CRUD routes under ``CACHED_RECORDS_PREFIX``.
        source: The module source to write instead of the generated fixture app.
        sections: Further top-level sections, such as ``checks`` or ``celery``.
        packages: Additional packages to scan.

    Returns:
        Path of the written YAML config file.
    """
    module = (
        f"{_MODULE_PREFIX}_{_NON_IDENTIFIER.sub('_', f'{tmp_path.parent.name}_{tmp_path.name}')}"
    )
    if source is None:
        source = _APP_SOURCE.format(prefix=prefix, route_path=route_path, id_field=id_field)
    if with_cached_model:
        source += _CACHED_MODEL_SOURCE.format(cached_prefix=CACHED_RECORDS_PREFIX)
    package = tmp_path / module
    package.mkdir()
    (package / "__init__.py").write_text(source, encoding="utf-8")
    config: dict[str, Any] = {
        "app": {
            "name": "config-demo",
            "code_path": ".",
            "packages": [module, *packages],
        },
    }
    config["stores"] = {"settings": {"cursors": {"signing": "ephemeral"}, **(settings or {})}}
    if store is not None:
        config["stores"]["default"] = dict(store)
    if cache is not None:
        config["cache"] = dict(cache)
    if identity is not None:
        config["identity"] = dict(identity)
    if rest is not None:
        config["app"]["rest"] = rest
    if sql is not None:
        config["sql"] = sql
    if observability is not None:
        config["observability"] = observability
    config.update(sections or {})
    config_path = tmp_path / "app.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(config_path)


WriteConfig = Callable[[Mapping[str, object]], str]
"""The ``write_config`` fixture: write a configuration document, return its path."""


class ProjectFactory(Protocol):
    """Write a fixture project in its own directory *name*; see :func:`write_project`."""

    def __call__(
        self,
        name: str = ...,
        *,
        rest: dict[str, Any] | None = ...,
        sql: dict[str, Any] | None = ...,
        observability: dict[str, Any] | None = ...,
        settings: dict[str, Any] | None = ...,
        store: Mapping[str, object] | None = ...,
        cache: dict[str, Any] | None = ...,
        identity: dict[str, Any] | None = ...,
        prefix: str = ...,
        route_path: str = ...,
        id_field: str = ...,
        with_cached_model: bool = ...,
        source: str | None = ...,
        sections: Mapping[str, Any] | None = ...,
        packages: tuple[str, ...] = ...,
    ) -> str: ...


def composition_project(
    ctx: ConfigContext,
    *,
    environment: Environment = Environment.TEST,
    app: AppConfig | None = None,
    code_path: Path | None = None,
    config_root: Path | None = None,
    installed: InstalledEntryPoints | None = None,
) -> Project:
    """What ``Project.load`` would have resolved from files holding *ctx*.

    Without *app*, the ``app`` section of *ctx* is decoded, as its
    ``observability`` section always is; the paths default to the working
    directory and *installed* to the session's entry points.
    """
    return Project(
        config=ctx,
        environment=environment,
        code_path=code_path if code_path is not None else Path.cwd(),
        config_root=config_root if config_root is not None else Path.cwd(),
        app=app if app is not None else ctx.section(ConfigSection.APP, AppConfig),
        observability=Observability.noop(),
        observability_config=ctx.section_or_default(
            ConfigSection.OBSERVABILITY, ObservabilityConfig, ObservabilityConfig()
        ),
        installed=installed if installed is not None else environment_entry_points(),
    )


def scanning(project: Project, *modules: str) -> Project:
    """*project*, its ``app.packages`` listing *modules* besides its own."""
    app = msgspec.structs.replace(project.app, packages=[*project.app.packages, *modules])
    return replace(project, app=app)


class Serving:
    """An adapter composing exactly the models, use cases and jobs it is given, with *overrides*.

    *lenient* is passed to its recipe as :attr:`Recipe.lenient`.
    """

    def __init__(
        self,
        *models: type[BaseModel],
        use_cases: tuple[type, ...] = (),
        jobs: tuple[type, ...] = (),
        overrides: tuple[Callable[[LoomContainer], None], ...] = (),
        lenient: bool = False,
    ) -> None:
        self.discovered = AppComponents(
            models=models, use_cases=cast(Any, use_cases), jobs=cast(Any, jobs)
        )
        self.overrides = overrides
        self.lenient = lenient

    def recipe(self, project: Project) -> Recipe:
        del project
        return Recipe(
            profile=SERVER_PROFILE,
            discovered=self.discovered,
            overrides=self.overrides,
            lenient=self.lenient,
        )

    def mount(self, application: Application) -> Application:
        return application


class WithOverrides:
    """Apply registration callbacks to an adapter's recipe in a composition test."""

    def __init__(self, adapter: Any, *overrides: Callable[[LoomContainer], None]) -> None:
        self._adapter = adapter
        self._overrides = overrides

    def recipe(self, project: Project) -> Recipe:
        """Return the wrapped adapter's recipe with registrations."""
        recipe = self._adapter.recipe(project)
        return replace(recipe, overrides=(*recipe.overrides, *self._overrides))

    def mount(self, application: Application) -> Any:
        """Bind the wrapped adapter."""
        return self._adapter.mount(application)


class ExecutorCommits:
    """Inspect an executor's commit coordinator and its unit-of-work factories."""

    def __init__(self, executor: UseCaseExecutor) -> None:
        self._executor = executor

    @classmethod
    def of(cls, application: Application) -> ExecutorCommits:
        """Inspect the executor that runs the application's use cases."""
        return cls(application.kernel.executor)

    @property
    def coordinator(self) -> Any:
        """Return the coordinator for top-level writes, if configured."""
        top_level = self._executor._boundaries._top_level  # noqa: SLF001
        return getattr(top_level, "coordinator", None)

    def uow_factory(self, key: StoreKey = DEFAULT_STORE) -> UnitOfWorkFactory | None:
        """Return the factory for the given store, if configured."""
        coordinator = self.coordinator
        return None if coordinator is None else coordinator._factories.get(key)  # noqa: SLF001


@dataclass(frozen=True, slots=True)
class FixtureProjects:
    """Write each fixture project in its own directory under *root*; see :func:`write_project`."""

    root: Path

    def __call__(self, name: str = "app", **options: Any) -> str:
        directory = self.root / name
        directory.mkdir()
        return write_project(directory, **options)


@pytest.fixture
def fixture_project(tmp_path: Path) -> ProjectFactory:
    """Write a discoverable fixture project in its own directory and return its config path.

    Each name gets its own directory and module, so one test can compose
    several applications side by side. Keyword arguments go to
    :func:`write_project`.
    """
    return FixtureProjects(tmp_path)


@pytest.fixture
def sealed_container() -> LoomContainer:
    """An empty container, sealed as composition hands it to after-seal work."""
    container = LoomContainer()
    container.seal()
    return container


@pytest.fixture
def executors() -> Iterator[list[object]]:
    """Every ``UseCaseExecutor`` constructed during the test, in order."""
    with CallCounter(UseCaseExecutor.__init__.__code__) as calls:
        yield calls.receivers


class ApplicationOpenings:
    """Record application openings and closings through the original context manager."""

    def __init__(self, running: Callable[..., Any], events: list[str]) -> None:
        self._running = running
        self.events = events

    @asynccontextmanager
    async def __call__(self, application: Application, **kwargs: Any) -> AsyncIterator[Application]:
        self.events.append("open")
        async with self._running(application, **kwargs) as opened:
            yield opened
        self.events.append("close")


@pytest.fixture
def application_openings(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record ``"open"`` and ``"close"`` each time an :class:`Application` runs."""
    openings = ApplicationOpenings(Application.running, [])
    monkeypatch.setattr(Application, "running", partialmethod(openings))
    return openings.events


def application_of(*resources: Resource, jobs: JobService | None = None) -> Application:
    """An application owning *resources*, whose composition facts play no part in its lifecycle.

    Its jobs are *jobs*; without them they go to a recording transport, so waiting
    until they are idle returns at once.
    """
    unused = cast(Any, SimpleNamespace())
    container = LoomContainer()
    container.register_instance(
        JobService, JobService(RecordingJobTransport()) if jobs is None else jobs
    )
    return Application(
        kernel=cast(Any, SimpleNamespace(container=container)),
        config=unused,
        environment=unused,
        code_path=unused,
        discovered=unused,
        observability=unused,
        sql=unused,
        ai=unused,
        resources=resources,
    )


class TaskAffine:
    """Refuses, as ``AgentHost`` and an MCP client do, an exit from a task it was not entered in.

    Attributes:
        entered_in: The task that entered it.
        exited_in: The task that exited it, once it has.
    """

    def __init__(self) -> None:
        self.entered_in: asyncio.Task[Any] | None = None
        self.exited_in: asyncio.Task[Any] | None = None

    def resource(self) -> Resource:
        """The agent runtime slot of an application, opening and closing this."""
        return Resource(kind=ResourceKind.AGENTS, name="agents", manager=self.opened)

    def opened(self) -> TaskAffine:
        """This slot itself, as the context manager an open enters."""
        return self

    async def __aenter__(self) -> None:
        self.entered_in = asyncio.current_task()

    async def __aexit__(self, *exc_info: object) -> None:
        current = asyncio.current_task()
        if current is not self.entered_in:
            raise RuntimeError("must be exited by the task that entered it")
        self.exited_in = current
