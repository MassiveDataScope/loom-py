"""ETL engine loading for runner wiring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import cast

from loom.core.config import ConfigError
from loom.core.plugins.entrypoints import EntryPointNotFoundError, InstalledEntryPoints
from loom.etl.ports.contracts import EtlEngine

_ENGINE_ENTRY_POINT_GROUP = "loom.etl.engines"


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


__all__ = ["EtlEngines"]
