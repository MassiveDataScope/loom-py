"""Runtime wiring helpers for ETL runner dependencies.

Internal module — not part of the public API.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Final, Protocol, cast

import msgspec

from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.errors import InvalidUse
from loom.core.plugins.optional import import_optional
from loom.etl._uri import is_cloud_path
from loom.etl.checkpoint import CheckpointStore, FsspecTempCleaner, TempCleaner
from loom.etl.checkpoint._io._polars import _PolarsCheckpointIO
from loom.etl.checkpoint._io._spark import _SparkCheckpointIO
from loom.etl.checkpoint._options import encryption_options
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import LineageStore, LineageWriter, TableLineageStore
from loom.etl.ports.contracts import (
    AgentBatchRunner,
    ClientCommandExecutor,
    SourceReader,
    TargetWriter,
)
from loom.etl.runner._agents import UnservedAgents
from loom.etl.runner._engines import load_etl_engine
from loom.etl.storage._config import StorageConfig, StorageEngine

_log = logging.getLogger(__name__)

_AGENTS_ISLAND: Final = "loom.ai.etl"


class _CheckpointConfig(Protocol):
    """Structural protocol satisfied by every StorageConfig variant."""

    @property
    def checkpoint_root(self) -> str: ...

    @property
    def checkpoint_storage_options(self) -> dict[str, str]: ...


def make_backends(
    config: StorageConfig,
    spark: Any = None,
) -> tuple[SourceReader, TargetWriter]:
    """Instantiate reader and writer from *config*.

    Args:
        config: Resolved storage config.
        spark: Active SparkSession. Required for Unity Catalog.

    Returns:
        Pair ``(reader, writer)``.

    Selection rule:
        * ``spark is not None`` -> Spark backends.
        * ``spark is None`` -> Polars backends.

    Raises:
        InvalidUse: If ``storage.engine='spark'`` but ``spark`` is not provided.
    """
    if config.engine == "spark" and spark is None:
        raise InvalidUse(
            "A SparkSession is required when storage.engine='spark'. "
            "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
        )
    resolved = _session_config(config, spark)
    return load_etl_engine(resolved.engine).create_backends(resolved, spark)


def make_checkpoint_store(
    config: _CheckpointConfig,
    spark: Any = None,
    cleaner: TempCleaner | None = None,
) -> CheckpointStore | None:
    """Build a checkpoint store from config or return ``None`` when disabled."""
    if not config.checkpoint_root:
        return None
    if not is_cloud_path(config.checkpoint_root):
        raise ConfigError(
            "checkpoint_root must be a cloud URI (s3://, gs://, abfss://, ...). "
            "Local checkpoint paths are not supported."
        )
    resolved_cleaner = cleaner or FsspecTempCleaner(
        storage_options=config.checkpoint_storage_options or {}
    )
    backend = _make_checkpoint_backend(spark, config.checkpoint_storage_options or {})
    return CheckpointStore(
        root=config.checkpoint_root,
        backend=backend,
        cleaner=resolved_cleaner,
    )


def make_lineage_writer(
    storage: StorageConfig,
    lineage: LineageConfig,
    spark: Any = None,
) -> LineageWriter | None:
    """Build a lineage writer from storage/lineage config."""
    if not lineage.enabled:
        return None
    lineage.validate()
    resolved = _session_config(storage, spark)
    return load_etl_engine(resolved.engine).create_lineage_writer(resolved, lineage, spark)


def make_lineage_store(
    storage: StorageConfig,
    lineage: LineageConfig,
    spark: Any = None,
) -> LineageStore | None:
    """Build a lineage store from storage/lineage config."""
    if not lineage.enabled:
        return None
    lineage.validate()
    resolved = _session_config(storage, spark)
    writer = load_etl_engine(resolved.engine).create_lineage_writer(resolved, lineage, spark)
    if lineage.database:
        return TableLineageStore(writer, database=lineage.database)
    return TableLineageStore(writer, database="")


def make_client_executor(
    config: StorageConfig,
    spark: Any = None,
) -> ClientCommandExecutor | None:
    """Build a client command executor from config or return ``None``.

    Args:
        config: Resolved storage config.
        spark: Active SparkSession. Required for the Spark engine.

    Returns:
        An executor when the engine and config support client steps,
        or ``None`` when no client backend is configured.
    """
    resolved = _session_config(config, spark)
    return load_etl_engine(resolved.engine).create_client_executor(resolved, spark)


class _AgentsIsland(Protocol):
    """What :data:`_AGENTS_ISLAND` publishes."""

    def agent_runner(self, context: ConfigContext, *, root: Path) -> AgentBatchRunner: ...


def make_agent_runner(
    context: ConfigContext, root: Path, *, config: StorageConfig, spark: Any = None
) -> AgentBatchRunner | None:
    """Build the agent runner of the config's ``ai:`` section, or return ``None``.

    The AI pillar is loaded by module path only when the section is present
    and the engine is Polars, so a pipeline without agents never imports it.
    On Spark the runner refuses every ``WithAgent`` at compile time.

    Args:
        context: Config the runner was built from.
        root: Directory holding the YAML; ``ai.root`` resolves against it.
        config: Resolved storage config, which decides the engine.
        spark: Active SparkSession, when one is given.

    Returns:
        The runner, or ``None`` when the config declares no ``ai:`` section.

    Raises:
        MissingExtraError: When the ``etl-polars`` extra is not installed.
    """
    if not context.has(ConfigSection.AI):
        return None
    engine = StorageEngine(_session_config(config, spark).engine)
    if engine != StorageEngine.POLARS:
        return UnservedAgents(engine)
    island = cast(_AgentsIsland, import_optional(_AGENTS_ISLAND, extra="etl-polars"))
    return island.agent_runner(context, root=root)


def agents_for_engine(
    agents: AgentBatchRunner | None, config: StorageConfig, spark: Any = None
) -> AgentBatchRunner | None:
    """Return *agents*, or a runner refusing every ``WithAgent`` when the engine is not Polars.

    Args:
        agents: Agent runner given to the ETL runner, if any.
        config: Resolved storage config, which decides the engine.
        spark: Active SparkSession, when one is given.

    Returns:
        *agents* on Polars, when it is ``None`` or when it already refuses;
        otherwise the refusing runner.
    """
    engine = StorageEngine(_session_config(config, spark).engine)
    if agents is None or engine == StorageEngine.POLARS or isinstance(agents, UnservedAgents):
        return agents
    return UnservedAgents(engine)


def _make_checkpoint_backend(spark: Any, storage_options: dict[str, str]) -> Any:
    if spark is not None:
        encryption = encryption_options(storage_options)
        if encryption:
            _log.warning(
                EtlEvent.CHECKPOINT_ENCRYPTION_IGNORED,
                extra={EtlKey.OPTION_KEYS: sorted(encryption)},
            )
        return _SparkCheckpointIO(spark)
    return _PolarsCheckpointIO(storage_options)


def _session_config(config: StorageConfig, spark: Any) -> StorageConfig:
    """*config* with the engine the run uses: Spark whenever a Spark session is given."""
    if spark is None or config.engine == StorageEngine.SPARK.value:
        return config
    return msgspec.structs.replace(config, engine=StorageEngine.SPARK.value)


__all__ = [
    "make_backends",
    "make_checkpoint_store",
    "make_agent_runner",
    "agents_for_engine",
    "make_client_executor",
    "make_lineage_writer",
    "make_lineage_store",
]
