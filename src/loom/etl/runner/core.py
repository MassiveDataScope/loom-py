"""ETLRunner — single entry point that wires config, compiler, and executor."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol, cast

from loom.core.errors import InvalidUse

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

from loom.core.checks import CheckScope, enforce_deploy_checks
from loom.core.composition_checks import CoreCompositionChecks
from loom.core.config import ConfigContext, ConfigResolver, ConfigSection
from loom.core.config.convert import convert_config
from loom.core.environment import Environment, resolve_environment
from loom.core.observability.observability import Observability
from loom.core.observability.protocol import LifecycleObserver
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.plugins.optional import import_optional
from loom.core.runner import flush_runner
from loom.etl.checkpoint import CheckpointStore, FsspecTempCleaner, TempCleaner
from loom.etl.compiler import ETLCompiler, filter_plan
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.executor import ETLExecutor, ParallelDispatcher
from loom.etl.lineage._config import ETLObservabilityConfig
from loom.etl.lineage._observer import LineageObserver
from loom.etl.lineage._records import RunContext
from loom.etl.lineage.sinks import TableLineageStore
from loom.etl.pipeline._pipeline import ETLPipeline
from loom.etl.ports.contracts import (
    AgentBatchRunner,
    ClientCommandExecutor,
    SourceReader,
    TargetWriter,
)
from loom.etl.runner._agents import UnservedAgents
from loom.etl.runner._engines import EtlEngines
from loom.etl.runner.config_loader import _load_context, _parse_sections, config_dir
from loom.etl.storage._config import (
    StorageConfig,
    StorageEngine,
    convert_storage_config,
    normalise_storage_section,
)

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
        observers: Lifecycle observers wrapped in a composite observer.
        dispatcher: Parallel task dispatcher.
        config_context: Config the steps' ``FromConfig`` values come from.
            :meth:`run` checks every declared key against it before any step
            runs, and each step resolves its values when it executes.
        agents: Runner of the agents the steps' ``WithAgent`` declare.
            :meth:`run` checks every declaration against it before any step
            runs.
    """

    def __init__(
        self,
        reader: SourceReader,
        writer: TargetWriter,
        observability: Observability | None = None,
        dispatcher: ParallelDispatcher | None = None,
        checkpoint_store: CheckpointStore | None = None,
        client_executor: ClientCommandExecutor | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
    ) -> None:
        self._executor = ETLExecutor(
            reader,
            writer,
            observability or Observability.noop(),
            dispatcher,
            checkpoint_store,
            client_executor,
            config_context,
            agents,
        )
        self._compiler = ETLCompiler(config_context=config_context, agents=agents)
        self._checkpoint_store = checkpoint_store

    @classmethod
    def from_config(
        cls,
        config: StorageConfig,
        obs_config: ETLObservabilityConfig | None = None,
        *,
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
        production and staging, except the REST ones; without one there is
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
                production or staging.
        """
        if installed is None:
            installed = InstalledEntryPoints.read()
        engine = config.run_engine(spark)
        config.validate(engine)
        resolved_environment = resolve_environment(environment)
        resolved_obs_config = obs_config or ETLObservabilityConfig()
        observability = Observability.from_config(
            resolved_obs_config, environment=resolved_environment
        )
        if config_context is not None:
            enforce_deploy_checks(
                config_context,
                resolved_environment,
                installed=installed,
                scope=CheckScope.without_rest(),
                composition=CoreCompositionChecks(
                    config=config_context, installed=installed
                ).checks(),
            )
        return cls._assemble(
            config,
            resolved_obs_config,
            observability,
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
        backends = EtlEngines(installed).load(engine).for_run(config, spark)
        reader, writer = backends.io()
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
        checkpoint_store = None
        if config.checkpoint_root:
            resolved_cleaner = cleaner or FsspecTempCleaner(
                storage_options=config.checkpoint_storage_options or {}
            )
            checkpoint_store = CheckpointStore(
                root=config.checkpoint_root,
                backend=backends.checkpoint_io(),
                cleaner=resolved_cleaner,
            )
        if agents is not None and not isinstance(agents, UnservedAgents):
            agents = UnservedAgents.for_engine(engine) or agents
        return cls(
            reader,
            writer,
            observability,
            dispatcher,
            checkpoint_store,
            backends.client_executor(),
            config_context,
            agents,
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
        The ``LOOM__*`` variables merge last. In production and staging the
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
            resolvers: Resolvers for ``${name:key}`` placeholders, registered
                before the built-in ``secrets`` and ``ssm`` defaults.  A
                resolver named like a default replaces it.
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
        resolved_environment = resolve_environment(environment)
        context = _load_context(path, resolvers=resolvers, environment=resolved_environment)
        _log.debug(EtlEvent.YAML_LOADED, extra={EtlKey.URI: path})
        storage_config, obs_config = _parse_sections(context)
        engine = storage_config.run_engine(spark)
        storage_config.validate(engine)
        observability = Observability.from_config(obs_config, environment=resolved_environment)
        enforce_deploy_checks(
            context,
            resolved_environment,
            installed=installed,
            scope=CheckScope.without_rest(),
            composition=CoreCompositionChecks(config=context, installed=installed).checks(),
        )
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
        obs_config: ETLObservabilityConfig | None = None,
        *,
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
            obs_config,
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
        observability: dict[str, Any] | None = None,
        *,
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
        storage_config = convert_storage_config(normalise_storage_section(storage))
        obs_config = (
            convert_config(observability, ETLObservabilityConfig, strict=True)
            if observability is not None
            else ETLObservabilityConfig()
        )
        return cls.from_config(
            storage_config,
            obs_config,
            spark=spark,
            dispatcher=dispatcher,
            cleaner=cleaner,
            environment=environment,
            installed=installed,
        )

    def run(
        self,
        pipeline: type[ETLPipeline[Any]],
        params: Any,
        *,
        include: Sequence[str] | None = None,
        correlation_id: str | None = None,
        run_id: str | None = None,
        attempt: int = 1,
        last_attempt: bool = True,
    ) -> None:
        """Compile, optionally filter, and execute *pipeline*.

        With a config context, compilation checks every ``FromConfig`` key of
        the pipeline before any step runs.

        Args:
            pipeline: ETLPipeline class to compile and execute.
            params: ETLParams instance for this run.
            include: If set, only steps whose names are in this sequence run.
            correlation_id: Logical business unit identifier, stable across retries.
            run_id: Execution-specific identifier for lineage records. If None,
                a random UUID is generated. Callers that share a traceability
                identifier with an orchestrator (e.g. Prefect) should pass it
                explicitly so lineage and orchestrator records align.
            attempt: Current attempt number (1-based).
            last_attempt: Whether this is the final allowed attempt.
        """
        plan = self._compiler.compile(pipeline)
        if include is not None:
            _log.debug(EtlEvent.PLAN_FILTERED, extra={EtlKey.PIPELINE: pipeline.__name__})
            plan = filter_plan(plan, include)
        ctx = RunContext(
            run_id=run_id if run_id is not None else str(uuid.uuid4()),
            correlation_id=correlation_id,
            attempt=attempt,
            last_attempt=last_attempt,
        )
        try:
            self._executor.run_pipeline(plan, params, ctx)
        finally:
            try:
                flush_runner(self)
            finally:
                if self._checkpoint_store is not None:
                    try:
                        self._checkpoint_store.cleanup_run(ctx.run_id)
                    except Exception:
                        _log.warning(
                            EtlEvent.CHECKPOINT_RUN_CLEANUP_FAILED,
                            extra={EtlKey.RUN_ID: ctx.run_id},
                            exc_info=True,
                        )

    def flush(self) -> None:
        """Flush buffered ETL observability sinks after a run."""
        self._executor.flush()

    def cleanup_correlation(self, correlation_id: str) -> None:
        """Remove all CORRELATION-scope intermediates for *correlation_id*."""
        if self._checkpoint_store is None:
            raise InvalidUse(
                "cleanup_correlation() requires checkpoint_root (storage.temp.root) "
                "to be configured in storage YAML."
            )
        self._checkpoint_store.cleanup_correlation(correlation_id)


__all__ = ["ETLRunner"]
