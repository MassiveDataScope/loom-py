"""The project an application composes from: its configuration, environment and code."""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, TextIO, TypeVar

from loom.composition import phases
from loom.composition.application import Application
from loom.composition.event import CompositionEvent, CompositionKey
from loom.connections.resolvers import with_built_in_resolvers
from loom.core.cache.wiring import CacheGateways
from loom.core.checks import CheckRun
from loom.core.config import ConfigContext, ConfigResolver
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.discovery.scanner import PackageScanner
from loom.core.environment import Environment, select_config_sources
from loom.core.locator import add_code_path
from loom.core.log_names import LogField
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.resources import Resource, ResourceKind, closing
from loom.core.stores.catalog import StoreCatalog
from loom.core.stores.sql import SqlConfig

if TYPE_CHECKING:
    from loom.composition.recipe import Runtime
    from loom.core.discovery.base import AppComponents


_log = logging.getLogger(__name__)

T = TypeVar("T")


@dataclass(frozen=True, kw_only=True)
class _Declaration:
    """What a loaded configuration declares before any plugin resolves.

    The step of :meth:`Project.load` before the entry points are read. Decoding
    it puts the application's code directory on ``sys.path`` (once; a directory
    that does not exist is left out), so the entry points read afterwards
    include the ones that directory registers.
    """

    loaded: LoadedConfig
    app: AppConfig
    observability_config: ObservabilityConfig
    code_path: Path

    @classmethod
    def decode(cls, loaded: LoadedConfig, *, code_path: str | None) -> _Declaration:
        """Decode the ``observability`` and ``app`` sections, then add the code directory.

        Raises:
            ConfigError: When either section is invalid.
        """
        observability_config = ObservabilityConfig.from_context(loaded.config)
        app = AppConfig.from_config(loaded.config)
        return cls(
            loaded=loaded,
            app=app,
            observability_config=observability_config,
            code_path=add_code_path(
                code_path if code_path is not None else app.code_path, loaded.config_root
            ),
        )

    def project(
        self, *, installed: InstalledEntryPoints, log_stream: TextIO | None = None
    ) -> Project:
        """The project of this declaration, its observability configured."""
        loaded = self.loaded
        return Project(
            config=loaded.config,
            environment=loaded.environment,
            code_path=self.code_path,
            config_root=loaded.config_root,
            app=self.app,
            observability=Observability.from_config(
                self.observability_config,
                environment=loaded.environment,
                service_name=self.app.name,
                service_version=self.app.version,
                log_stream=log_stream,
            ),
            observability_config=self.observability_config,
            installed=installed,
        )


@dataclass(frozen=True, kw_only=True)
class Project:
    """What an application declares: configuration, environment and code, not yet composed.

    Args:
        config: Loaded configuration, overrides applied.
        environment: Environment resolved once for the whole application.
        code_path: Application code directory, already on ``sys.path``.
        config_root: Directory of the first configuration file.
        app: The ``app`` keys every entry point reads.
        observability: Logging, tracing and metrics, configured before
            anything else can fail.
        observability_config: The ``observability`` section *observability*
            was built from; a runtime reads its own keys there.
        installed: The entry points plugins resolve from.
    """

    config: ConfigContext
    environment: Environment
    code_path: Path
    config_root: Path
    app: AppConfig
    observability: Observability
    observability_config: ObservabilityConfig
    installed: InstalledEntryPoints = field(compare=False, repr=False)

    @classmethod
    def load(
        cls,
        *config_paths: str,
        config_dir: str | None = None,
        environment: Environment | str | None = None,
        code_path: str | None = None,
        resolvers: Sequence[ConfigResolver] = (),
        caller: str = "Project.load",
        installed: InstalledEntryPoints | None = None,
    ) -> Project:
        """Load the configuration, environment and code an application composes from.

        ``app.code_path`` joins ``sys.path`` before the entry points are read, so
        the default read includes the ones that directory registers.

        Args:
            *config_paths: See :func:`~loom.composition.create_app`.
            config_dir: See :func:`~loom.composition.create_app`.
            environment: See :func:`~loom.composition.create_app`.
            code_path: See :func:`~loom.composition.create_app`.
            resolvers: See :func:`~loom.composition.create_app`.
            caller: Entry point named when the paths are invalid. Loom's own entry
                points pass their name; callers leave the default.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.

        Returns:
            The loaded project.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        loaded = LoadedConfig.from_sources(
            *select_config_sources(config_paths, config_dir, caller=caller),
            environment=environment,
            resolvers=with_built_in_resolvers(resolvers),
        )
        declaration = _Declaration.decode(loaded, code_path=code_path)
        if installed is None:
            installed = InstalledEntryPoints.read()
        return declaration.project(installed=installed)

    @classmethod
    def from_loaded(
        cls,
        loaded: LoadedConfig,
        *,
        installed: InstalledEntryPoints,
        code_path: str | None = None,
        log_stream: TextIO | None = None,
    ) -> Project:
        """The project start-up composes from *loaded*: placeholders resolve as they are read.

        Args:
            loaded: Configuration, environment and configuration root, as loaded.
            installed: The entry points plugins resolve from.
            code_path: See :func:`~loom.composition.create_app`.
            log_stream: Where loom's log handler writes; stdout when omitted.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        return _Declaration.decode(loaded, code_path=code_path).project(
            installed=installed, log_stream=log_stream
        )

    @functools.cached_property
    def checks(self) -> CheckRun:
        """The deploy-check run of this composition; its check sets read :attr:`discovered`."""
        return CheckRun(self.config, self.installed, self.environment, scan=lambda: self.discovered)

    @functools.cached_property
    def discovered(self) -> AppComponents:
        """What the scan of ``app.packages`` found, with the ``app.agents`` globs; scanned once.

        Raises:
            ConfigError: When a package cannot be scanned.
        """
        return PackageScanner(
            self.app.packages, entry_points=self.app.entry_points, installed=self.installed
        ).discover(agents=self.app.agents)

    @functools.cached_property
    def sql_config(self) -> SqlConfig | None:
        """The ``sql:`` section, decoded once for every reader; ``None`` when absent.

        Raises:
            ConfigError: When the section is invalid or holds a retired key.
        """
        return SqlConfig.declared_in(self.config)

    @functools.cached_property
    def catalog(self) -> StoreCatalog:
        """The stores ``stores`` declares, loaded once for the whole composition.

        Raises:
            ConfigError: When the store catalog does not load, a retired
                persistence key or a connection-only ``stores.default`` included.
        """
        return StoreCatalog.from_config(self.config, installed=self.installed)

    def compose(
        self,
        runtime: Runtime[object],
    ) -> Application:
        """Compose the application *runtime* asks for, without mounting a transport.

        Opens nothing: building a backend creates its engine or client, not a
        connection. :meth:`Application.check` and :meth:`Application.running`
        are what reach the outside. Logs one ``loom.composition.composed`` info
        event with the milliseconds of each phase.

        Args:
            runtime: Whose recipe to compose.

        Returns:
            The composed, closed application.

        Raises:
            ConfigError: When a package in ``app.packages`` cannot be scanned,
                a model belongs to a store the catalog does not serve, or the
                store section is invalid, or a job transport cannot be built, or two
                resources share a ``kind:name`` or a readiness key.
            JoinedAutocommitStore: When a use case declares ``Joined`` on a store
                that cannot roll back.
            UncomposedWriteStore: When a use case or job writes to a store with
                no unit of work.
            DeployCheckError: When a deploy check of level error fails in a
                deployed environment.
            ReservedBindingError: When an installer binds a framework-owned key.
        """
        clock = phases.PhaseClock()
        clock.lap("scan", self.discovered)
        recipe = clock.lap("plan", phases.plan(self, runtime))
        self.observability.running_as(recipe.log_runtime)
        stores = clock.lap("build_stores", phases.build_stores(self, recipe))
        installers = phases.build_installers(self.config, recipe.discovered.installers)
        kernel, sql, job_resources = clock.lap(
            "register", phases.register(self, recipe, stores, installers)
        )
        analysis = clock.lap("analysed", recipe.analysed(kernel.factory.graph))
        ai = clock.lap("wire_ai", phases.wire_ai(self, recipe, kernel, analysis, sql))
        phases.seal(kernel, analysis, recipe, catalog=self.catalog, factories=stores.factories)
        if recipe.after_seal is not None:
            recipe.after_seal(kernel.container)
        clock.lap("seal", None)
        gateways = kernel.container.resolve_or_none(CacheGateways)
        cache = () if gateways is None else gateways.named()
        discovered = recipe.discovered
        roster = phases.ResourceRoster()
        roster.add(
            "loom",
            (
                Resource(
                    kind=ResourceKind.AWS,
                    name="clients",
                    manager=closing(lambda: asyncio.to_thread(recipe.aws.close)),
                ),
                *job_resources,
                *(
                    Resource(kind=ResourceKind.CACHE, name=name, manager=closing(gateway.close))
                    for name, gateway in cache
                ),
                *(resource for resource in (sql.resource, ai.resource) if resource is not None),
                *stores.resources,
            ),
        )
        for installer in installers:
            roster.add(type(installer).__qualname__, installer.resources(kernel.container))
        application = Application(
            kernel=kernel,
            config=self.config,
            environment=self.environment,
            code_path=self.code_path,
            discovered=discovered,
            observability=self.observability,
            sql=sql,
            ai=ai,
            job_settings=stores.job_settings,
            resources=roster.resources,
        )
        _log.info(
            CompositionEvent.APPLICATION_COMPOSED,
            extra={
                LogField.USE_CASE_COUNT: len(discovered.use_cases),
                **{CompositionKey.PHASE_MS.of(phase): ms for phase, ms in clock.ms.items()},
                LogField.DURATION_MS: clock.total_ms,
            },
        )
        return application

    def serve(
        self,
        runtime: Runtime[T],
    ) -> T:
        """Compose the application *runtime* asks for and mount its transport on it.

        Args:
            runtime: The transport, and how it wants the application composed.

        Returns:
            What *runtime* mounts: an ASGI app, a Celery app, a handler.

        Raises:
            ConfigError: As :meth:`compose`.
            DeployCheckError: As :meth:`compose`.
            ReservedBindingError: As :meth:`compose`.
        """
        return runtime.mount(self.compose(runtime))
