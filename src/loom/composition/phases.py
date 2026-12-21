"""The objects :meth:`~loom.composition.project.Project.compose` composes an application with.

:class:`Composition` runs the phases after the runtime's recipe is taken;
:class:`PhaseClock` times each of them; :class:`Stores` holds what the store
phase builds; :class:`ResourceRoster` gathers the application's resources.
"""

from __future__ import annotations

import asyncio
import functools
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, TypeVar

from loom.composition._ai import AiWiring
from loom.composition._closed_store import ClosedStore
from loom.composition._jobs import configure_job_service
from loom.composition._reserved import reserved_keys
from loom.composition._sql import SqlWiring
from loom.composition.application import Application
from loom.composition.errors import ReservedBindingError
from loom.composition.recipe import Recipe
from loom.connections.aws import AwsClients
from loom.core.authz.elevation import ElevationSink
from loom.core.bootstrap import BootstrapError, Kernel
from loom.core.bootstrap.kernel import ContainerRecipe, KernelRecipe
from loom.core.cache.wiring import CacheGateways, CacheRegistration
from loom.core.config import ConfigError, ConfigSection
from loom.core.di.container import LoomContainer, ResolutionError
from loom.core.di.graph import GraphAnalysis
from loom.core.di.installer import Installer
from loom.core.engine.declared_observers import build_execution_observers
from loom.core.engine.execution_observer import FanOutExecutionObserver
from loom.core.environment import Environment
from loom.core.identity import DEFAULT_MAX_DELEGATION_SECONDS, IdentityContext
from loom.core.job.config import JobSettings
from loom.core.model import BaseModel
from loom.core.observability.observability import Observability
from loom.core.resources import Resource, ResourceKind, closing
from loom.core.stores import StorePluginContext, StoreWiring
from loom.core.stores.catalog import (
    DEFAULT_STORE,
    DEFAULT_STORE_PATH,
    StoreCatalog,
    StoreKey,
    StoreSetting,
)
from loom.core.stores.elevation import ScopedElevationSink
from loom.core.stores.repository import CursorCodec, RepositoryCatalog
from loom.core.stores.uow.abc import UnitOfWorkFactory
from loom.core.stores.uow.coordinator import ROLLBACK_TIMEOUT_S, OrderedCommits
from loom.core.use_case.factory import ModelRead
from loom.core.use_case.kinds import AGENT, MCP

if TYPE_CHECKING:
    from loom.composition.project import Project

T = TypeVar("T")


class PhaseClock:
    """The milliseconds of each composition phase, each from the end of the one before."""

    def __init__(self) -> None:
        self.started = self._mark = time.perf_counter()
        self.ms: dict[str, float] = {}

    def lap(self, phase: str, result: T) -> T:
        """Record *phase* as ending now and hand its *result* back.

        Args:
            phase: The phase's name.
            result: What the phase returned.

        Returns:
            *result*.
        """
        now = time.perf_counter()
        self.ms[phase] = (now - self._mark) * 1000
        self._mark = now
        return result

    @property
    def total_ms(self) -> float:
        """The milliseconds since the clock started."""
        return (time.perf_counter() - self.started) * 1000


@dataclass(frozen=True, slots=True, kw_only=True)
class Stores:
    """The job settings, and one wiring per store the discovered models use.

    Args:
        job_settings: Each discovered job's settings.
        store_plugins: The name of the store plugin each store's wiring was built by.
        models: The models each store serves.
        wirings: Each store's wiring, its models prepared.
        catalog: The declared stores, those the entry point does not open marked so.
    """

    catalog: StoreCatalog
    job_settings: JobSettings
    store_plugins: dict[StoreKey, str]
    models: dict[StoreKey, tuple[type[BaseModel], ...]]
    wirings: dict[StoreKey, StoreWiring]

    @classmethod
    def build(cls, project: Project, recipe: Recipe) -> Stores:
        """Read each job's settings, then build and prepare every store the discovered models use.

        The stores share one cursor codec, built only when
        ``stores.settings.cursors`` is configured. A declared store the recipe
        does not open is wired closed: its section is not read.

        Args:
            project: What the application composes from.
            recipe: What it composes; its AWS clients are the store backends' own.

        Returns:
            The job settings and the stores.

        Raises:
            ConfigError: When a job's settings, a store section or, for a store
                ``stores.settings.cursors`` is invalid, or a
                store is named after the default store's backend.
        """
        ctx, discovered = project.config, recipe.discovered
        catalog = recipe.stores_in(project.catalog)
        job_settings = JobSettings.from_config(ctx, discovered.jobs)
        stores = catalog.models_by_store(discovered.models)
        backends = {
            key: catalog.resolve_plugin(key, default=recipe.default_store_plugin) for key in stores
        }
        default_label = backends[DEFAULT_STORE].name
        if default_label in stores:
            raise ConfigError(
                f"{ConfigSection.STORES}.{default_label} would report its readiness under the "
                f"key of {DEFAULT_STORE_PATH}, named after its backend; rename the store"
            )
        opened = any(spec is None or spec.opened for spec in map(catalog.specs.get, stores))
        cursor_codec = recipe.build_cursor_codec(ctx) if opened else CursorCodec.disabled()
        wirings: dict[StoreKey, StoreWiring] = {}
        for key, models in stores.items():
            spec = catalog.specs.get(key)
            if spec is not None and not spec.opened:
                wirings[key] = ClosedStore(key, backends[key]).wiring(models)
                continue
            context = StorePluginContext(
                recipe.profile,
                pool_metrics=recipe.pool_metrics,
                connection_only=recipe.connection_only,
                catalog=catalog,
                store=key,
                cursor_codec=cursor_codec,
                aws=recipe.aws,
            )
            wiring = wirings[key] = backends[key].build(ctx, models, context)
            wiring.prepare_models(models)
        return cls(
            catalog=catalog,
            job_settings=job_settings,
            store_plugins={key: backends[key].name for key in stores},
            models=stores,
            wirings=wirings,
        )

    @property
    def factories(self) -> dict[StoreKey, UnitOfWorkFactory]:
        """The unit-of-work factory of every store that has one."""
        return {key: w.uow_factory for key, w in self.wirings.items() if w.uow_factory is not None}

    @property
    def resources(self) -> tuple[Resource, ...]:
        """One resource per store; the default store's readiness is keyed by its backend's name."""
        return tuple(
            Resource(
                kind=ResourceKind.STORE,
                name=key,
                manager=wiring.lifespan_init,
                check=wiring.startup_checks,
                readiness=wiring.readiness,
                readiness_key=self.store_plugins[key] if key == DEFAULT_STORE else key,
            )
            for key, wiring in self.wirings.items()
        )

    def register_repositories(self, container: LoomContainer) -> None:
        """Register each store's repositories, then the ``RepositoryCatalog`` over them."""
        for wiring in self.wirings.values():
            wiring.repo_registration_module(container)
        container.register_instance(RepositoryCatalog, RepositoryCatalog(container, self.models))


class ResourceRoster:
    """The resources of an application, each owner's, unique by label and by readiness key."""

    def __init__(self) -> None:
        self._resources: list[Resource] = []
        self._label_owners: dict[str, str] = {}
        self._readiness_owners: dict[str, str] = {}

    @property
    def resources(self) -> tuple[Resource, ...]:
        """Every resource added, in the order added."""
        return tuple(self._resources)

    def add(self, owner: str, resources: Iterable[Resource]) -> None:
        """Add *resources* as *owner*'s.

        Raises:
            ConfigError: When a resource has the label or the readiness key of
                one already added; the message names both owners.
        """
        for resource in resources:
            self._claim(self._label_owners, resource.label, owner, "resource")
            if resource.answers_health_probe:
                self._claim(self._readiness_owners, resource.readiness_key, owner, "readiness key")
            self._resources.append(resource)

    @staticmethod
    def _claim(owners: dict[str, str], name: str, owner: str, what: str) -> None:
        if name in owners:
            raise ConfigError(
                f"{owner} declares the {what} {name!r}, which {owners[name]} already declares"
            )
        owners[name] = owner


@dataclass(frozen=True, slots=True, kw_only=True)
class Composition:
    """The application one project composes from one recipe, phase after phase.

    The phases after the recipe is taken, in order: :meth:`Stores.build`
    builds every store before any registration; the registration fills the
    container and builds the kernel; :meth:`Recipe.analysed` analyses the
    dependency graph; :meth:`AiWiring.build` builds the optional agent host;
    the seal seals the container. Nothing registers after the registration.

    Args:
        project: What the application composes from.
        recipe: What it composes, the runtime's.
        clock: The clock each phase ends a lap of.
    """

    project: Project
    recipe: Recipe
    clock: PhaseClock

    def application(self) -> Application:
        """Run each phase in order and gather the composed application's resources.

        Every record logged from the first phase on names the recipe's runtime.

        Returns:
            The composed, closed application.

        Raises:
            ConfigError: When a store section, a job transport or a resource
                is invalid, or two resources share a ``kind:name`` or a
                readiness key.
            ReservedBindingError: When an installer or an override binds a
                framework-owned key.
            BootstrapError: Wrapping a failure of a module, of a use case's
                compilation or of the seal.
            AgentCompilationError: When an ``Agent()`` or ``Mcp()``
                declaration cannot be satisfied.
        """
        self.project.observability.running_as(self.recipe.log_runtime)
        project, recipe, clock = self.project, self.recipe, self.clock
        stores = clock.lap("build_stores", Stores.build(project, recipe))
        installers = recipe.discovered.build_installers(project.config)
        kernel, sql, job_resources = clock.lap("register", self._register(stores, installers))
        analysis = clock.lap("analysed", recipe.analysed(kernel.factory.graph))
        ai = clock.lap("wire_ai", AiWiring.build(project, recipe, kernel, analysis, sql.config))
        self._seal(kernel, analysis, stores)
        if recipe.after_seal is not None:
            recipe.after_seal(kernel.container)
        clock.lap("seal", None)
        gateways = kernel.container.resolve_or_none(CacheGateways)
        cache = () if gateways is None else gateways.named()
        roster = ResourceRoster()
        roster.add(
            "loom",
            (
                Resource(
                    kind=ResourceKind.AWS,
                    name="clients",
                    manager=closing(functools.partial(asyncio.to_thread, recipe.aws.close)),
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
        return Application(
            kernel=kernel,
            config=project.config,
            environment=project.environment,
            code_path=project.code_path,
            discovered=recipe.discovered,
            observability=project.observability,
            sql=sql,
            ai=ai,
            job_settings=stores.job_settings,
            resources=roster.resources,
        )

    def _register(
        self, stores: Stores, installers: tuple[Installer, ...]
    ) -> tuple[Kernel, SqlWiring, tuple[Resource, ...]]:
        """Fill a container and build the kernel on it, then register the job service and SQL.

        The order: the seed keys (the application's ``AppConfig``,
        ``Environment``, ``Observability``, ``StoreCatalog`` and the recipe's
        ``AwsClients``, which the job transports and the stores share); the
        discovered installers; the recipe's overrides; each store's repositories and the
        ``RepositoryCatalog`` over them; the cache module; the framework's keys,
        among them the kernel, whose construction compiles the discovered use
        cases; the job service; the SQL collaborators. The installers and
        the overrides run first, so the framework's defaults leave what they bound
        alone; either one binding a key the framework owns fails right after it
        runs. The container is validated when the application is sealed.

        Args:
            stores: The stores, whose repositories and units of work it registers.
            installers: The discovered installers, built by
                :meth:`~loom.core.discovery.base.AppComponents.build_installers`.

        Returns:
            The kernel, the SQL wiring and the job transports' resources.

        Raises:
            ConfigError: When an entry of ``observability.execution_observers`` is not a
                buildable execution observer, a ``ConfiguredInstaller`` section, the ``cache``
                section, an elevation,
                ``stores.settings.rollback_timeout``,
                ``identity.max_delegation_seconds`` or the ``sql`` section is
                invalid. Raised as is.
            ReservedBindingError: When a caller module or an override binds or
                replaces a framework-owned key.
            BootstrapError: Wrapping any other failure of a module or of a use
                case's compilation.
            TypeError: When the authorization entry supplies a value that is not an AuthzPolicy.
            JobTransportError: When the job transport is unknown or its extra is
                missing. Raised as is.
            SQSQueueConfigError: When SQS serves a job it cannot route. Raised as is.
        """
        project, recipe = self.project, self.recipe
        ctx, catalog, observability = project.config, stores.catalog, project.observability
        cache = CacheRegistration.from_context(ctx)
        IdentityContext.limit_delegation_to(
            ctx.positive_seconds("identity.max_delegation_seconds", DEFAULT_MAX_DELEGATION_SECONDS)
        )
        policy = project.authz_policy
        sink = ScopedElevationSink.from_wirings(stores.wirings, policy)
        factories = stores.factories
        coordinator = (
            OrderedCommits(
                factories,
                rollback_timeout=ctx.positive_seconds(
                    StoreSetting.ROLLBACK_TIMEOUT.path, ROLLBACK_TIMEOUT_S
                ),
            )
            if factories
            else None
        )
        execution_observer = FanOutExecutionObserver.combine(
            recipe.execution_observer,
            build_execution_observers(project.observability_config.execution_observers),
        )
        seeds: dict[object, object] = {
            type(project.app): project.app,
            Environment: project.environment,
            Observability: observability,
            StoreCatalog: catalog,
            AwsClients: recipe.aws,
        }
        filling = ContainerRecipe(
            seeds=seeds,
            modules=(*(installer.install for installer in installers), *recipe.overrides),
            reserved=reserved_keys(catalog.specs),
            error=ReservedBindingError.for_key,
            authz_policy=policy,
        )
        with filling.fill() as container:
            stores.register_repositories(container)
            cache(container)
            if sink is not None:
                container.register_instance(ElevationSink, sink)
            kernel = KernelRecipe(
                recipe.discovered.compilables,
                execution_observer=execution_observer,
                coordinator=coordinator,
            ).install(container)
        job_resources = configure_job_service(
            ctx,
            kernel,
            observability,
            transport=project.app.job_service,
            jobs=recipe.discovered.jobs,
            callbacks=recipe.discovered.callbacks,
            settings=stores.job_settings,
            aws=recipe.aws,
            can_wait_in_process=recipe.profile.can_wait_in_process,
        )
        sql = SqlWiring.from_config(project.sql_config)
        sql.register(kernel.container, observability)
        return kernel, sql, job_resources

    def _seal(self, kernel: Kernel, analysis: GraphAnalysis, stores: Stores) -> None:
        """Seal the container, build its singletons, refuse an unservable store, verify use cases.

        The container refuses a singleton the analysed graph reaches that
        declares a kind no resolver is bound for. A lenient recipe defers the
        agent and MCP kinds (such a singleton is not built and fails at its first
        resolve) and stops after building the singletons. The model
        reads of every use case and job are verified, in every composition.

        Args:
            kernel: The kernel to seal.
            analysis: The analysed dependency graph.
            stores: The stores; those with a unit of work can serve a write.

        Raises:
            BootstrapError: Wrapping the refusal of such a singleton, with its
                path, or the failure of an ``APPLICATION`` binding's
                instantiation, cause chained.
            CompilationError: When a use case or job does not compile.
            UncomposedWriteStore: See
                :meth:`~loom.core.engine.plan.ExecutionPlan.refuse_unservable`.
            JoinedAutocommitStore: See
                :meth:`~loom.core.engine.plan.ExecutionPlan.refuse_unservable`.
            ResolutionError: When a use case's dependency or marker read cannot be served.
        """
        lenient = self.recipe.lenient
        try:
            kernel.container.seal(
                analysis, deferred=(AGENT, MCP) if lenient else (), strict=not lenient
            )
        except ResolutionError as exc:
            raise BootstrapError(f"Bootstrap failed: {exc}") from exc
        if lenient:
            return
        catalog, factories = stores.catalog, stores.factories
        reads: list[ModelRead] = []
        for component in self.recipe.discovered.compilables:
            compiled = kernel.compiler.compile(component)
            compiled.refuse_unservable(catalog, factories)
            reads.extend(compiled.model_reads())
        kernel.factory.verify(reads=reads)
