"""ETLRunner — single entry point that wires config, compiler, and executor."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol, cast

from loom.core.errors import InvalidUse

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

from loom.core.checks import CheckRun, CheckScope
from loom.core.config import ConfigContext, ConfigResolver, ConfigSection
from loom.core.config.convert import convert_config
from loom.core.environment import Environment
from loom.core.observability.observability import Observability
from loom.core.observability.protocol import LifecycleObserver
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.plugins.optional import import_optional
from loom.core.runner import flush_runner
from loom.etl._run_attempt import RunAttempt
from loom.etl.compiler import ETLCompiler
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.executor import ETLExecutor, ParallelDispatcher
from loom.etl.lineage._config import ETLObservabilityConfig
from loom.etl.lineage._observer import LineageObserver
from loom.etl.lineage.sinks import TableLineageStore
from loom.etl.pipeline._pipeline import ETLPipeline
from loom.etl.ports import (
    AgentBatchRunner,
    ClientCommandExecutor,
    SourceReader,
    TargetWriter,
)
from loom.etl.ports._engines import ETLEngines
from loom.etl.runner._agents import UnservedAgents
from loom.etl.runner.config_loader import ETLConfig, config_dir
from loom.etl.storage._config import (
    StorageConfig,
    StorageEngine,
    convert_storage_config,
    normalise_storage_section,
)
from loom.etl.storage._routing import TableRouting
from loom.etl.temp import FsspecTempCleaner, TempCleaner, TempStore

_log = logging.getLogger(__name__)

_AGENTS_ISLAND: Final = "loom.ai.etl"


class _AgentsIsland(Protocol):
    """What :data:`_AGENTS_ISLAND` publishes."""

    def agent_runner(
        self, context: ConfigContext, *, root: Path, installed: InstalledEntryPoints
    ) -> AgentBatchRunner: ...


class ETLRunner:
    """Wire storage config, backend I/O, and executor into one callable.

    Args:
        reader: Source reader implementation.
        writer: Target writer implementation.
        observability: Shared observability. Defaults to a no-op.
        dispatcher: Parallel task dispatcher.
        config_context: Config the steps' ``FromConfig`` values come from.
            :meth:`run` checks every declared key against it before any step
            runs, and each step resolves its values when it executes.
        agents: Runner of the agents the steps' ``WithAgent`` declare.
            :meth:`run` checks every declaration against it before any step
            runs.
        compiler: Compiler of the pipelines; one over *config_context* and
            *agents* when omitted.
    """

    def __init__(
        self,
        reader: SourceReader,
        writer: TargetWriter,
        *,
        observability: Observability | None = None,
        dispatcher: ParallelDispatcher | None = None,
        temp_store: TempStore | None = None,
        client_executor: ClientCommandExecutor | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
        compiler: ETLCompiler | None = None,
    ) -> None:
        self._executor = ETLExecutor(
            reader,
            writer,
            observability=observability or Observability.noop(),
            dispatcher=dispatcher,
            temp_store=temp_store,
            client_executor=client_executor,
            config_context=config_context,
            agents=agents,
        )
        self._compiler = compiler or ETLCompiler(config_context=config_context, agents=agents)
        self._temp_store = temp_store

    @classmethod
    def from_config(
        cls,
        config: StorageConfig,
        *,
        observability: ETLObservabilityConfig | None = None,
        spark: SparkSession | None = None,
        dispatcher: ParallelDispatcher | None = None,
        cleaner: TempCleaner | None = None,
        extra_observers: Sequence[LifecycleObserver] | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
        environment: Environment | str | None = None,
        installed: InstalledEntryPoints | None = None,
    ) -> ETLRunner:
        """Build an :class:`ETLRunner` from resolved config objects.

        The environment is resolved once (*environment*, else ``LOOM_ENV``,
        else production; see :mod:`loom.core.environment`) and drives the
        logger defaults. With a *config_context* the deploy checks run in
        a deployed environment, except the REST ones; without one there is
        no configuration to check.

        Args:
            extra_observers: Optional additional :class:`LifecycleObserver`
                instances appended after the config-derived ones. Use this
                to inject orchestrator-specific observers (e.g. the Prefect
                TaskRun observer) without subclassing the runner.
            config_context: Config the steps' ``FromConfig`` values come from.
            agents: Runner of the agents the steps' ``WithAgent`` declare. On
                Spark every declaration is refused at compile time with
                ``AGENT_UNSUPPORTED_ENGINE``: agents map Polars frames only.
            environment: Environment of the run; overrides ``LOOM_ENV``.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.

        Raises:
            DeployCheckError: When a deploy check of level error fails in
                a deployed environment.
        """
        if installed is None:
            installed = InstalledEntryPoints.read()
        engine = config.run_engine(spark)
        config.validate(engine)
        resolved_environment = Environment.resolve(environment)
        resolved_obs_config = observability or ETLObservabilityConfig()
        shared_observability = Observability.from_config(
            resolved_obs_config, environment=resolved_environment
        )
        if config_context is not None:
            CheckRun(config_context, installed, resolved_environment).enforce(
                CheckScope.without_rest()
            )
        return cls._assemble(
            config,
            resolved_obs_config,
            shared_observability,
            engine=engine,
            spark=spark,
            dispatcher=dispatcher,
            cleaner=cleaner,
            extra_observers=extra_observers,
            config_context=config_context,
            agents=agents,
            installed=installed,
        )

    @classmethod
    def _assemble(
        cls,
        config: StorageConfig,
        obs_config: ETLObservabilityConfig,
        observability: Observability,
        *,
        engine: StorageEngine,
        spark: SparkSession | None = None,
        dispatcher: ParallelDispatcher | None = None,
        cleaner: TempCleaner | None = None,
        extra_observers: Sequence[LifecycleObserver] | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
        installed: InstalledEntryPoints,
    ) -> ETLRunner:
        """Wire the backends once the environment, logger and checks are settled."""
        routing = TableRouting.from_routes(config.store_routes, config_context, installed)
        etl_engine = ETLEngines(installed).load(engine)
        backends = etl_engine.for_run(config, spark)
        routed = (
            routing.built(
                {
                    backend: connector.from_store
                    for backend, connector in etl_engine.store_connectors.items()
                }
            )
            if routing
            else {}
        )
        reader, writer = backends.io(routed) if routed else backends.io()
        lineage = obs_config.lineage
        if lineage.enabled:
            lineage.validate()
            lineage_store = TableLineageStore(
                backends.lineage_writer(lineage), database=lineage.database
            )
            observability = Observability(
                [*observability.observers, LineageObserver(lineage_store)]
            )
        if extra_observers:
            observability = Observability([*observability.observers, *extra_observers])
        temp_store = None
        if config.temp_root:
            resolved_cleaner = cleaner or FsspecTempCleaner(
                storage_options=config.temp_storage_options or {}
            )
            temp_store = TempStore(
                root=config.temp_root,
                backend=backends.temp_io(),
                cleaner=resolved_cleaner,
            )
        if agents is not None and not isinstance(agents, UnservedAgents):
            agents = UnservedAgents.for_engine(engine) or agents
        return cls(
            reader,
            writer,
            observability=observability,
            dispatcher=dispatcher,
            temp_store=temp_store,
            client_executor=backends.client_executor(),
            config_context=config_context,
            agents=agents,
            compiler=ETLCompiler(
                config_context=config_context,
                agents=agents,
                routing=routing,
                store_connectors=etl_engine.store_connectors if routing else None,
            ),
        )

    @staticmethod
    def _agents_from(
        context: ConfigContext,
        root: Path,
        *,
        engine: StorageEngine,
        installed: InstalledEntryPoints,
    ) -> AgentBatchRunner | None:
        """Build the agent runner of the config's ``ai:`` section, or return ``None``.

        The AI pillar is loaded by module path only when the section is present
        and the engine serves agents, so a pipeline without agents never imports
        it. On any other engine the runner refuses every ``WithAgent`` at compile
        time.

        Args:
            context: Config the runner is built from.
            root: Directory holding the YAML; ``ai.root`` resolves against it.
            engine: The engine of the run.
            installed: The entry points of the root; the agent runner resolves
                its AI engine among them.

        Returns:
            The runner, or ``None`` when the config declares no ``ai:`` section.

        Raises:
            MissingExtraError: When the ``etl-polars`` extra is not installed.
        """
        if not context.has(ConfigSection.AI):
            return None
        unserved = UnservedAgents.for_engine(engine)
        if unserved is not None:
            return unserved
        island = cast(_AgentsIsland, import_optional(_AGENTS_ISLAND, extra="etl-polars"))
        return island.agent_runner(context, root=root, installed=installed)

    @classmethod
    def from_yaml(
        cls,
        path: str,
        *,
        resolvers: Sequence[ConfigResolver] = (),
        spark: SparkSession | None = None,
        dispatcher: ParallelDispatcher | None = None,
        extra_observers: Sequence[LifecycleObserver] | None = None,
        environment: Environment | str | None = None,
        installed: InstalledEntryPoints | None = None,
    ) -> ETLRunner:
        """Load config from a YAML file or a config directory and build an :class:`ETLRunner`.

        *path* is a file or a cloud URI, loaded alone, or a local directory,
        which loads ``base.yaml`` then ``<environment>.yaml`` when present.
        The ``LOOM__*`` variables merge last. In a deployed environment the
        deploy checks run before any step, agent or backend is set up.

        ``storage.tables`` and ``storage.files`` accept the list form or a
        mapping keyed by logical name, and ``storage.tables``, ``storage.files``
        and ``storage.profiles`` are merged by key across ``includes``, with
        duplicate keys reported as an error.

        The whole file backs the steps' ``FromConfig`` values, so a step may
        read a key outside ``storage:`` (``respondio.api_token``); it is
        resolved, with its interpolations and resolvers, when the step runs.

        An ``ai:`` section serves the steps' ``WithAgent`` declarations; its
        ``specs`` globs resolve against ``ai.root``, a path relative to the
        directory holding the YAML (the working directory for a cloud URI),
        or against that directory when ``ai.root`` is absent, and may not
        leave it.

        Args:
            resolvers: Resolvers for ``${name:key}`` placeholders; the name
                ``secrets`` is loom's own and refused.
            extra_observers: Optional additional :class:`LifecycleObserver`
                instances forwarded to :meth:`from_config`.
            environment: Environment of the run; overrides ``LOOM_ENV``. Picks
                the overlay of a config directory.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.
        """
        if installed is None:
            installed = InstalledEntryPoints.read()
        resolved_environment = Environment.resolve(environment)
        config = ETLConfig.from_yaml(path, resolvers=resolvers, environment=resolved_environment)
        context = config.context
        _log.debug(ETLEvent.YAML_LOADED, extra={ETLKey.URI: path})
        storage_config, obs_config = config.parse_sections()
        engine = storage_config.run_engine(spark)
        storage_config.validate(engine)
        observability = Observability.from_config(obs_config, environment=resolved_environment)
        CheckRun(context, installed, resolved_environment).enforce(CheckScope.without_rest())
        return cls._assemble(
            storage_config,
            obs_config,
            observability,
            engine=engine,
            spark=spark,
            dispatcher=dispatcher,
            extra_observers=extra_observers,
            config_context=context,
            agents=cls._agents_from(context, config_dir(path), engine=engine, installed=installed),
            installed=installed,
        )

    @classmethod
    def from_spark(
        cls,
        spark: SparkSession,
        *,
        observability: ETLObservabilityConfig | None = None,
        dispatcher: ParallelDispatcher | None = None,
        cleaner: TempCleaner | None = None,
        environment: Environment | str | None = None,
        installed: InstalledEntryPoints | None = None,
    ) -> ETLRunner:
        """Build an :class:`ETLRunner` using Spark as the execution engine.

        *environment* drives the logger defaults; with no configuration file
        there is nothing for the deploy checks to read.

        Args:
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.
        """
        config = StorageConfig(engine="spark")
        return cls.from_config(
            config,
            observability=observability,
            spark=spark,
            dispatcher=dispatcher,
            cleaner=cleaner,
            environment=environment,
            installed=installed,
        )

    @classmethod
    def from_dict(
        cls,
        storage: dict[str, Any],
        *,
        observability: dict[str, Any] | None = None,
        spark: SparkSession | None = None,
        dispatcher: ParallelDispatcher | None = None,
        cleaner: TempCleaner | None = None,
        environment: Environment | str | None = None,
        installed: InstalledEntryPoints | None = None,
    ) -> ETLRunner:
        """Build an :class:`ETLRunner` from pre-resolved plain Python dicts.

        *environment* drives the logger defaults; the dicts are no
        configuration file, so no deploy check runs.

        ``storage.tables`` and ``storage.files`` accept the list form or a
        mapping keyed by logical name. A ``path.profile: <name>`` key is
        replaced by the fields of ``storage.profiles[<name>]`` the path does
        not set itself.

        Args:
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.

        Raises:
            ConfigError: When a mapping entry carries a ``name`` different from
                its key, a ``path.profile`` is not declared in
                ``storage.profiles``, or a profile carries ``uri``.
            msgspec.ValidationError: When the storage shape is invalid,
                including a profile with an unknown field.
        """
        resolved = Environment.resolve(environment)
        storage_config = convert_storage_config(
            normalise_storage_section(storage), environment=resolved
        )
        obs_config = (
            convert_config(observability, ETLObservabilityConfig, strict=True, environment=resolved)
            if observability is not None
            else ETLObservabilityConfig()
        )
        return cls.from_config(
            storage_config,
            observability=obs_config,
            spark=spark,
            dispatcher=dispatcher,
            cleaner=cleaner,
            environment=resolved,
            installed=installed,
        )

    def run(
        self,
        pipeline: type[ETLPipeline[Any]],
        params: Any,
        *,
        include: Sequence[str] | None = None,
        attempt: RunAttempt | None = None,
        finishes_run: bool = True,
    ) -> None:
        """Compile, optionally filter, and execute *pipeline*.

        With a config context, compilation checks every ``FromConfig`` key of
        the pipeline before any step runs.

        One call is one attempt. A caller that splits an attempt into several
        calls gets several attempts, each with its own temporaries. The
        ``RUN_KEY`` temporaries are deleted when the attempt succeeds and
        finishes the run; a selection that keeps no step runs nothing and leaves
        them. They are also
        deleted before a first attempt, whatever steps it selects, so a new run
        never reads what an earlier one left. Nothing here keeps two runs of one
        key apart, and they would delete each other's ``RUN_KEY`` temporaries:
        :class:`~loom.etl.deployment.DeploymentRunCoordinator` with a progress
        store does.

        Args:
            pipeline: ETLPipeline class to compile and execute.
            params: ETLParams instance for this run.
            include: If set, only steps whose names are in this sequence run.
            attempt: The attempt this call is. ``None`` opens a new run. A
                retry passes :meth:`RunAttempt.next_attempt` of the failed one,
                which keeps its ``RUN_KEY`` temporaries.
            finishes_run: Whether the run is done once this attempt succeeds.
                ``False`` keeps the ``RUN_KEY`` temporaries, for a later attempt or
                until the caller ends the run with :meth:`cleanup_run_key`.

        Raises:
            InvalidUse: When a selected step writes or reads a ``RUN_KEY`` temporary
                and *attempt* has no run key. No step has run.
            InvalidValue: When temporaries are configured and the attempt id cannot
                name a folder. No step has run.
        """
        compiled = plan = self._compiler.compile(pipeline)
        if include is not None:
            _log.debug(ETLEvent.PLAN_FILTERED, extra={ETLKey.PIPELINE: pipeline.__name__})
            plan = compiled.filtered(include)
        attempt = attempt or RunAttempt.first()
        if self._temp_store is not None:
            self._temp_store.open_attempt(attempt)
        needed = compiled.run_key_temp_names & plan.temp_names
        if needed and not attempt.run_key:
            raise InvalidUse(
                f"Temporaries {sorted(needed)} have TempScope.RUN_KEY and need a run key. "
                "Pass attempt=RunAttempt.first(run_key=...) to ETLRunner.run()."
            )
        if self._temp_store is not None and plan.steps:
            self._temp_store.discard_earlier_runs(attempt)
        finished = False
        try:
            self._executor.run_pipeline(plan, params, attempt)
            finished = finishes_run and bool(plan.steps)
        finally:
            try:
                flush_runner(self)
            finally:
                if self._temp_store is not None:
                    self._temp_store.close_attempt(attempt, run_finished=finished)

    def flush(self) -> None:
        """Flush buffered ETL observability sinks after a run."""
        self._executor.flush()

    def cleanup_run_key(self, run_key: str) -> None:
        """Delete the ``RUN_KEY`` intermediates of a run that no attempt will continue."""
        if self._temp_store is None:
            raise InvalidUse(
                "cleanup_run_key() requires temp_root (storage.temp.root) "
                "to be configured in storage YAML."
            )
        self._temp_store.cleanup_run_key(run_key)


__all__ = ["ETLRunner"]
