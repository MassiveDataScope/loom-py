"""What an entry point declares, and the contract every runtime fulfils."""

from __future__ import annotations

import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol, TypeVar, runtime_checkable

from loom.connections.aws import AwsClients
from loom.core.bootstrap import BootstrapError
from loom.core.checks import UNSCOPED, CheckScope
from loom.core.di.graph import (
    ClassNode,
    DependencyGraph,
    DependencyGraphError,
    GraphAnalysis,
)
from loom.core.logger import LogRuntime
from loom.core.stores.catalog import NONE_BACKEND
from loom.core.stores.repository import CursorCodec

if TYPE_CHECKING:
    from loom.composition.application import Application
    from loom.composition.project import Project
    from loom.core.config import ConfigContext
    from loom.core.di.container import LoomContainer
    from loom.core.discovery.base import AppComponents
    from loom.core.engine.execution_observer import ExecutionObserver
    from loom.core.stores.catalog import StoreCatalog
    from loom.core.stores.profile import PoolMetricsSink, RuntimeProfile

T_co = TypeVar("T_co", covariant=True)


@dataclass(frozen=True, kw_only=True)
class Recipe:
    """How an entry point wants its application composed.

    Args:
        profile: Pool defaults of the entry point (server, worker, ...).
        discovered: Use cases, models, interfaces, job callbacks and agent specs, final:
            with whatever the runtime added or pruned.
        default_store_plugin: Store plugin of the default store when ``stores.default``
            is not declared.
        check_scope: Configuration paths whose deploy checks this entry point
            requires or leaves out, such as ``app.rest`` for a worker.
        agents: Whether this entry point hosts the agent host; without it
            an ``ai`` section is ignored and any compiled use case declaring
            an ``Agent()`` or ``Mcp()`` marker is refused at start-up.
        agent_endpoints: Whether this entry point serves its agents over
            HTTP endpoints too, so it builds every declared agent. Without
            them, agents are reached only through ``Agent()`` and ``Mcp()``
            markers.
        log_runtime: The kind of process the log records are written as
            coming from.
        execution_observer: Use-case and job execution observer, or ``None``.
        pool_metrics: Connection-pool metrics, only for an entry point that
            serves a scrape.
        connection_only: Ask the backend for its connection only, no
            repository; for an entry point with no model (see
            :class:`~loom.core.stores.StorePluginContext`).
        opened_stores: The declared stores this entry point opens, or ``None`` for
            every one. The repositories and sessions of the others stay bound, but
            their sections are never resolved and using one raises
            :class:`~loom.core.errors.StoreNotOpened`.
        aws: The application's AWS clients: the one object the stores, the job
            transports and the container's ``AwsClients`` binding share. The
            key is reserved, so no installer or override can replace it; a
            test supplies a recording or fake one here, through the testing
            harness.
        overrides: DI modules run right after the discovered installers, under the
            same reserved-key check; a test double of a repository binds under
            the key its store would bind it. Test-only, set by the testing
            harness: production dependencies and their settings belong in an
            ``Installer`` (see ``ConfiguredInstaller``), which the scan finds.
        after_seal: Called once with the sealed container, before gathering resources.
        lenient: Skip the checks a test double cannot pass: the deploy
            checks, the use-case factory's verification, the refusal of a
            store a component cannot write to, and the refusal of an agent
            marker on an entry point that hosts no agents. A missing binding
            an ``APPLICATION`` singleton needs is still refused. Set by the
            testing harness; no production entry point sets it.
    """

    profile: RuntimeProfile
    discovered: AppComponents
    default_store_plugin: str = NONE_BACKEND
    check_scope: CheckScope = UNSCOPED
    agents: bool = False
    agent_endpoints: bool = True
    log_runtime: LogRuntime = LogRuntime.CLI
    execution_observer: ExecutionObserver | None = None
    pool_metrics: PoolMetricsSink | None = None
    connection_only: bool = False
    opened_stores: frozenset[str] | None = None
    aws: AwsClients = field(default_factory=AwsClients)
    overrides: tuple[Callable[[LoomContainer], None], ...] = ()
    lenient: bool = False
    after_seal: Callable[[LoomContainer], None] | None = None

    def stores_in(self, declared: StoreCatalog) -> StoreCatalog:
        """The *declared* stores, those this entry point does not open marked so."""
        return declared if self.opened_stores is None else declared.opening(self.opened_stores)

    def analysed(self, graph: DependencyGraph) -> GraphAnalysis:
        """*graph* analysed from the classes loom builds: use cases, jobs, then callbacks.

        Each :class:`~loom.core.di.errors.DependencyUnresolvable` is emitted as a warning.

        Args:
            graph: The use-case factory's dependency graph.

        Returns:
            The analysis.

        Raises:
            BootstrapError: Wrapping the first structural refusal, cause chained.
        """
        discovered = self.discovered
        callbacks = tuple(map(ClassNode, discovered.callbacks))
        roots = (*map(ClassNode, discovered.compilables), *callbacks)
        refusals = (
            graph.lenient_refusals
            if self.lenient
            else (*graph.refusals, graph.refuse_unmapped_repository(frozenset(callbacks)))
        )
        try:
            analysis = graph.analyse(roots, refusals)
        except DependencyGraphError as exc:
            raise BootstrapError(f"Bootstrap failed: {exc}") from exc
        for warning in analysis.warnings:
            warnings.warn(warning, stacklevel=3)
        return analysis

    def build_cursor_codec(self, ctx: ConfigContext) -> CursorCodec:
        """The one cursor codec every store shares.

        Args:
            ctx: The configuration holding ``stores.settings.cursors``.

        Returns:
            The codec, which is disabled for a connection-only recipe and when
            ``stores.settings.cursors`` is not configured.

        Raises:
            ConfigError: When ``stores.settings.cursors`` is invalid.
        """
        return CursorCodec.disabled() if self.connection_only else CursorCodec.from_context(ctx)


class Runtime(Protocol[T_co]):
    """A transport mounted on a composed application.

    :meth:`recipe` declares what to compose and opens nothing. :meth:`mount`
    mounts the transport on the composed application and returns what the
    entry point serves (an ASGI app, a Celery app, a handler); it opens no
    resource either, since :meth:`Application.running` owns them and the
    platform's lifespan hook enters it. The exception is a platform with no
    lifespan hook, such as a Lambda function's Init: there :meth:`mount` opens
    the application through a :class:`~loom.composition.LoopHost` and returns
    an object that owns closing it.
    """

    def recipe(self, project: Project) -> Recipe:
        """Declare how to compose the application from *project*."""
        ...

    def mount(self, application: Application) -> T_co:
        """Mount the transport on *application*."""
        ...


@runtime_checkable
class ServiceRuntime(Protocol):
    """A runtime that names the service it serves before the configuration is read.

    :func:`~loom.composition.create_app` loads the configuration for that
    service, so even the ``app`` and ``observability`` sections open only the
    secrets it lists, and :meth:`~loom.composition.Project.compose` composes
    the application on a configuration that opens them.
    """

    @property
    def service(self) -> str | None:
        """The service served, by its name under ``services``.

        ``None`` for the one ``app.entry`` names.
        """
        ...
