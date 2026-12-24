"""A test application composed the way production composes, on a fresh SQLite file per run."""

from __future__ import annotations

import base64
import copy
import functools
import secrets
from collections.abc import AsyncGenerator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar, Final

from loom.composition.application import Application
from loom.composition.project import Project
from loom.composition.recipe import Recipe
from loom.core.config import ConfigContext
from loom.core.config.application import AppConfig
from loom.core.discovery.base import AppComponents
from loom.core.environment import Environment
from loom.core.errors import InvalidUse
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.profile import SERVER_PROFILE
from loom.core.stores.repository.cursor import MIN_KEY_BYTES
from loom.testing.data import make

_OWNED_STORE_KEYS: Final = frozenset({"backend", "url"})
_installed_entry_points: Final = functools.cache(InstalledEntryPoints.read)


@dataclass(frozen=True, slots=True)
class _Seed:
    model: type[Any]
    fields: Mapping[str, Any]

    def row(self) -> Any:
        return make(self.model, **self.fields)


@dataclass(frozen=True, slots=True, init=False)
class TestApp:
    """The application a test runs: the classes it composes and the rows it starts with.

    Declare it once and open it per test with :meth:`running`, which composes the
    real application through :meth:`Project.compose`, starts it on a fresh SQLite
    file and creates the seed rows through the real repositories. Every run
    starts from exactly the seed, so what one test writes no other test sees.
    Each ``with_`` method returns a modified copy; the original is unchanged.

    Example::

        SHOP = TestApp(TagProduct).with_seed(Category, id=1, name="tools")

        @pytest.fixture
        async def app(tmp_path):
            async with SHOP.running(tmp_path) as app:
                yield app

    Args:
        *classes: Models, use cases and jobs, grouped as discovery groups them.
    """

    __test__: ClassVar[bool] = False

    classes: tuple[type[Any], ...]
    _seeds: tuple[_Seed, ...]
    _store_config: Mapping[str, Any]

    def __init__(self, *classes: type[Any]) -> None:
        object.__setattr__(self, "classes", tuple(dict.fromkeys(classes)))
        object.__setattr__(self, "_seeds", ())
        object.__setattr__(self, "_store_config", MappingProxyType({}))

    def with_seed(self, model: type[Any], /, **fields: Any) -> TestApp:
        """Return a copy that also starts with one row of *model*.

        The row is built with :func:`~loom.testing.make` from *fields*, so only
        the fields that matter are given; rows are created in the order they are
        declared, parents of a foreign key first. *model* is composed too.
        """
        seed = _Seed(model, MappingProxyType(copy.deepcopy(fields)))
        return self._with(classes=(*self.classes, model), seeds=(*self._seeds, seed))

    def with_components(self, *classes: type[Any]) -> TestApp:
        """Return a copy that also composes *classes*."""
        return self._with(classes=(*self.classes, *classes))

    def with_store_config(self, **settings: Any) -> TestApp:
        """Return a copy whose store section also holds *settings*, such as ``schema``.

        Raises:
            InvalidUse: When *settings* names ``backend`` or ``url``, which the
                test application owns.
        """
        owned = sorted(_OWNED_STORE_KEYS & settings.keys())
        if owned:
            raise InvalidUse(f"TestApp owns the store's {', '.join(owned)}; set other keys")
        merged = copy.deepcopy({**self._store_config, **settings})
        return self._with(store_config=MappingProxyType(merged))

    @asynccontextmanager
    async def running(self, directory: Path) -> AsyncGenerator[Application]:
        """Compose and start the application in *directory*, seed it, and yield it.

        Args:
            directory: Where the database and its cursor key live; pytest's
                ``tmp_path``. Each run takes files of its own there.

        Raises:
            Exception: What composition, start-up or a seed row raised, with a
                note naming the classes this application composes. What the
                test body raises passes through without a note, unless closing
                the application fails too.
        """
        workspace = Path(directory) / f"loom-test-app-{secrets.token_hex(4)}"
        workspace.mkdir()
        url = f"sqlite+aiosqlite:///{workspace / 'app.sqlite'}"
        async with self._running_at(url, workspace) as running:
            yield running

    def recipe(self, project: Project) -> Recipe:
        """Compose exactly the declared classes, as a server would."""
        del project
        return Recipe(profile=SERVER_PROFILE, discovered=AppComponents.from_classes(self.classes))

    def mount(self, application: Application) -> Application:
        """Serve no transport: tests reach the application directly."""
        return application

    @asynccontextmanager
    async def _running_at(self, url: str, workspace: Path) -> AsyncGenerator[Application]:
        """Compose, start and seed the application on the database at *url*."""
        async with AsyncExitStack() as stack:
            try:
                application = self._project(url, workspace).compose(self)
                running = await stack.enter_async_context(application.running())
                for seed in self._seeds:
                    await running.repositories[seed.model].create(seed.row())
            except Exception as exc:
                composed = ", ".join(cls.__qualname__ for cls in self.classes)
                exc.add_note(f"TestApp composing {composed} did not start")
                raise
            yield running

    def _with(
        self,
        *,
        classes: tuple[type[Any], ...] | None = None,
        seeds: tuple[_Seed, ...] | None = None,
        store_config: Mapping[str, Any] | None = None,
    ) -> TestApp:
        copied = TestApp(*(self.classes if classes is None else classes))
        object.__setattr__(copied, "_seeds", self._seeds if seeds is None else seeds)
        object.__setattr__(
            copied, "_store_config", self._store_config if store_config is None else store_config
        )
        return copied

    def _project(self, url: str, workspace: Path) -> Project:
        key = base64.b64encode(secrets.token_bytes(MIN_KEY_BYTES)).decode()
        config = ConfigContext.from_dict(
            {
                "app": {"name": "test-app", "job_service": "inline"},
                "stores": {
                    "default": {
                        **copy.deepcopy(dict(self._store_config)),
                        "backend": "sqlalchemy",
                        "url": url,
                    },
                    "settings": {
                        "cursors": {
                            "signing": "signed",
                            "current_key_id": "test",
                            "keys": {"test": key},
                        }
                    },
                },
            }
        )
        return Project(
            config=config,
            environment=Environment.TEST,
            code_path=workspace,
            config_root=workspace,
            app=config.section("app", AppConfig),
            observability=Observability.noop(),
            observability_config=ObservabilityConfig(),
            installed=_installed_entry_points(),
        )
