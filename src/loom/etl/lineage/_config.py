"""ETL lineage configuration extending the core observability config."""

from __future__ import annotations

from typing import Any

import msgspec

from loom.core.config import ConfigError
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, RedactedMap
from loom.core.observability.config import LogObservabilityConfig, ObservabilityConfig
from loom.etl.storage._config import StorageConfig, StorageEngine, TablePathConfig
from loom.etl.storage._locator import Catalogs, StorageLocator


class LineageConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Persisted execution-lineage destination settings."""

    enabled: bool = False
    root: Dsn | None = None
    database: str = ""
    storage_options: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    writer: dict[str, Any] = msgspec.field(default_factory=dict)
    delta_config: dict[str, str | None] = msgspec.field(default_factory=dict)
    commit: dict[str, Any] = msgspec.field(default_factory=dict)

    def validate(self) -> None:
        """Validate that exactly one destination mode is configured when enabled."""
        if not self.enabled:
            return
        has_root = self.root is not None
        has_database = bool(self.database.strip())
        if has_root == has_database:
            raise ConfigError("lineage requires exactly one destination: root or database")

    def locator(self, storage: StorageConfig) -> StorageLocator:
        """Where the lineage tables live, whatever the table routes and root of *storage*.

        With :attr:`database`, a Spark session reads them from the catalogs of
        *storage* by name; otherwise they live under :attr:`root` with these
        write settings.
        """
        if self.database:
            return StorageLocator(catalogs=Catalogs(storage.catalogs, StorageEngine.SPARK))
        return StorageLocator.under(
            TablePathConfig(
                uri=self.root,
                storage_options=self.storage_options,
                writer=self.writer,
                delta_config=self.delta_config,
                commit=self.commit,
            )
        )


class ETLObservabilityConfig(ObservabilityConfig, frozen=True, kw_only=True):
    """ETL observability config extending the core runtime config with lineage."""

    log: LogObservabilityConfig = msgspec.field(
        default_factory=lambda: LogObservabilityConfig(enabled=False)
    )
    lineage: LineageConfig = msgspec.field(default_factory=LineageConfig)


__all__ = ["ETLObservabilityConfig", "LineageConfig"]
