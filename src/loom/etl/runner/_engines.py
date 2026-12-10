"""ETL engine loading for runner wiring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, cast, runtime_checkable

from loom.core.config import ConfigError
from loom.core.plugins.entrypoints import EntryPointNotFoundError, InstalledEntryPoints
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import LineageWriter
from loom.etl.ports.contracts import ClientCommandExecutor, SourceReader, TargetWriter
from loom.etl.storage._config import StorageConfig

_ENGINE_ENTRY_POINT_GROUP = "loom.etl.engines"


@runtime_checkable
class EtlEngine(Protocol):
    """Factory protocol for backend reader/writer pairs."""

    def create_backends(
        self,
        config: StorageConfig,
        spark: Any = None,
    ) -> tuple[SourceReader, TargetWriter]:
        """Create backend reader/writer pair for one engine."""
        ...

    def create_lineage_writer(
        self,
        config: StorageConfig,
        lineage: LineageConfig,
        spark: Any = None,
    ) -> LineageWriter:
        """Create lineage writer for ETL lineage persistence."""
        ...

    def create_client_executor(
        self,
        config: StorageConfig,
        spark: Any = None,
    ) -> ClientCommandExecutor | None:
        """Create a client command executor for ``ClientStep`` execution.

        Args:
            config: Resolved storage config.
            spark: Active SparkSession, when the engine is Spark.

        Returns:
            An executor when the engine and config support client steps,
            or ``None`` when no client backend is configured.
        """
        ...


@dataclass(frozen=True, slots=True)
class EtlEngines:
    """Load ETL engines from the entry points selected by a composition root."""

    installed: InstalledEntryPoints

    def load(self, engine: str) -> EtlEngine:
        """Build the registered engine, naming the alternatives on a miss.

        Raises:
            ConfigError: When the engine is not registered; the message names
                the registered engines.
        """
        try:
            provider_cls = cast(
                type[EtlEngine],
                self.installed.load(_ENGINE_ENTRY_POINT_GROUP, engine, on_duplicate="warn_first"),
            )
        except EntryPointNotFoundError as exc:
            available = ", ".join(exc.available) if exc.available else "none"
            raise ConfigError(
                "Unsupported storage.engine. "
                "No ETL engine registered in entry point group "
                f"'{_ENGINE_ENTRY_POINT_GROUP}'. Registered engines: {available}."
            ) from exc
        return provider_cls()


__all__ = ["EtlEngine", "EtlEngines"]
