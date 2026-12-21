"""The kinds of flow a per-flow YAML configures."""

from __future__ import annotations

from collections.abc import Mapping
from enum import Enum
from typing import Any

from loom.core.config.errors import ConfigError


class FlowKind(Enum):
    """Kind of flow, which decides the settings its YAML takes and how a run is named.

    Attributes:
        label: Name of the kind in error messages.
        refused_keys: Top-level keys the YAML of this kind must not set.
        names_run_by_run_key: Whether the launch parameter ``run_key`` names the run.
    """

    ETL = ("etl", (), True)
    BACKFILL = ("backfill", ("retry", "run_key_field"), False)
    MAINTENANCE = ("maintenance", ("retry", "run_key_field"), False)

    def __init__(
        self, label: str, refused_keys: tuple[str, ...], names_run_by_run_key: bool
    ) -> None:
        self.label = label
        self.refused_keys = refused_keys
        self.names_run_by_run_key = names_run_by_run_key

    def check(self, raw_cfg: Mapping[str, Any]) -> None:
        """Refuse a YAML that sets a key this kind of flow does not take.

        Args:
            raw_cfg: Top-level mapping of the document.

        Raises:
            ConfigError: When *raw_cfg* sets one of :attr:`refused_keys`.
        """
        for key in self.refused_keys:
            if key in raw_cfg:
                raise ConfigError(f"{self.label} flows do not take {key}; remove it")
