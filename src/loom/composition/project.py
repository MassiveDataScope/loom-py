"""The project an application composes from: its configuration, environment and code."""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, TypeVar

from loom.composition import phases
from loom.composition.application import Application
from loom.composition.event import CompositionEvent, CompositionKey
from loom.connections.resolvers import with_built_in_resolvers
from loom.core.cache.wiring import CacheGateways
from loom.core.config import ConfigContext, ConfigResolver, ConfigSection
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.discovery.scanner import PackageScanner
from loom.core.environment import Environment, select_config_sources
from loom.core.locator import add_code_path
from loom.core.log_names import LogField
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.resources import Resource, ResourceKind, closing
from loom.core.stores import resolve_store_plugin
from loom.core.stores.catalog import StoreCatalog, StoreKey, load_catalog

if TYPE_CHECKING:
    from loom.composition.recipe import Runtime
    from loom.core.discovery.base import AppComponents
    from loom.core.stores import StorePlugin


_log = logging.getLogger(__name__)

T = TypeVar("T")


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
    """

    config: ConfigContext
    environment: Environment
    code_path: Path
    config_root: Path
    app: AppConfig
    observability: Observability
    observability_config: ObservabilityConfig

    @classmethod
    def load(
        cls,
        *config_paths: str,
        config_dir: str | None = None,
        environment: Environment | str | None = None,
        code_path: str | None = None,
        resolvers: Sequence[ConfigResolver] = (),
        caller: str = "Project.load",
    ) -> Project:
        """Load the configuration, environment and code an application composes from.

        Args:
            *config_paths: See :func:`~loom.composition.create_app`.
            config_dir: See :func:`~loom.composition.create_app`.
            environment: See :func:`~loom.composition.create_app`.
            code_path: See :func:`~loom.composition.create_app`.
            resolvers: See :func:`~loom.composition.create_app`.
            caller: Entry point named when the paths are invalid. Loom's own entry
                points pass their name; callers leave the default.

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
        return cls.from_loaded(loaded, code_path=code_path)

    @classmethod
    def from_loaded(
        cls,
        loaded: LoadedConfig,
        *,
        code_path: str | None = None,
        observability: Observability | None = None,
    ) -> Project:
        """The project start-up composes from *loaded*: placeholders resolve as they are read.

        Args:
            loaded: The loaded configuration.
            code_path: See :func:`~loom.composition.create_app`.
            observability: Replaces the observability ``observability`` declares,
                which is still read and checked.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        observability_config = loaded.config.section_or_default(
            ConfigSection.OBSERVABILITY, ObservabilityConfig, ObservabilityConfig()
        )
        app_cfg = AppConfig.from_config(loaded.config)
        if observability is None:
            observability = Observability.from_config(
                observability_config,
                environment=loaded.environment,
                service_name=app_cfg.name,
                service_version=app_cfg.version,
            )
        return cls(
            config=loaded.config,
            environment=loaded.environment,
            code_path=add_code_path(
                code_path if code_path is not None else app_cfg.code_path, loaded.config_root
            ),
            config_root=loaded.config_root,
            app=app_cfg,
            observability=observability,
            observability_config=observability_config,
        )

    @functools.cached_property
    def discovered(self) -> AppComponents:
        """What the scan of ``app.packages`` found, with the ``app.agents`` globs; scanned once.

        Raises:
            ConfigError: When a package cannot be scanned.
        """
        return PackageScanner(self.app.packages, entry_points=self.app.entry_points).discover(
            agents=self.app.agents
        )

    @functools.cached_property
    def catalog(self) -> StoreCatalog:
        """The stores ``stores`` declares, loaded once for the whole composition.

        Raises:
            ConfigError: When the store catalog does not load, a retired
                persistence key or a connection-only ``stores.default`` included.
        """
        return load_catalog(self.config)

    def resolve_store_plugin(self, key: StoreKey, *, default: str) -> StorePlugin:
        """Build the backend ``stores.<key>.backend`` names; *default* without that store.

        Raises:
            ConfigError: As :attr:`catalog`, or when no backend is
                registered under that name.
        """
        spec = self.catalog.specs.get(key)
        return resolve_store_plugin(default) if spec is None else spec.resolve_plugin()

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
