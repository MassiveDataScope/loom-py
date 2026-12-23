"""Load and bind the ETL sections of a configuration."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

import msgspec

from loom.connections.aws import AwsSecretReader
from loom.core.config import (
    ConfigContext,
    ConfigError,
    ConfigResolver,
    ConfigSection,
)
from loom.core.config.application import LoadedConfig
from loom.core.config.convert import convert_config
from loom.core.connections.aws import AwsClientConfig
from loom.core.environment import Environment
from loom.etl._uri import is_cloud_path
from loom.etl.lineage._config import ETLObservabilityConfig
from loom.etl.storage._config import (
    STORAGE_KEYED_COLLECTIONS,
    StorageConfig,
    normalise_storage_section,
)


@dataclass(frozen=True, slots=True)
class ETLConfig:
    """ETL sections and the context that supplies their values.

    Interpolations stay lazy. A section is resolved when read, so the
    ``FromConfig`` keys outside these sections resolve when a step runs.
    """

    context: ConfigContext

    @classmethod
    def from_yaml(
        cls,
        path: str,
        *,
        resolvers: Sequence[ConfigResolver] = (),
        environment: Environment | str | None = None,
    ) -> Self:
        """Load a local file, cloud URI or directory of layered YAML.

        A directory loads ``base.yaml`` followed by the environment overlay.
        The ``LOOM__SECTION__KEY`` variables merge last.

        Args:
            path: A local YAML file or directory, or a cloud URI such as
                ``s3://``, ``gs://``, ``abfss://`` or ``r2://``.
            resolvers: Resolvers for ``${name:key}`` placeholders. A resolver
                with the same name as a built-in resolver replaces it.
            environment: Selects the directory overlay. If omitted, the
                environment resolves through :meth:`~loom.core.environment.Environment.resolve`.

        Raises:
            ConfigError: If a file cannot be read or parsed, or a keyed
                collection holds a duplicate key or mixes list and mapping forms.
        """
        loaded = LoadedConfig.from_sources(
            path,
            environment=environment,
            resolvers=resolvers,
            secret_reader=AwsSecretReader(),
            keyed_collections=STORAGE_KEYED_COLLECTIONS,
        )
        return cls(loaded.config)

    def parse_sections(self) -> tuple[StorageConfig, ETLObservabilityConfig]:
        """Resolve storage and observability in that order."""
        return self.parse_storage(), self.parse_observability()

    def parse_storage(self) -> StorageConfig:
        """Resolve storage, filling missing DynamoDB options from aws.

        Tables and files accept lists or mappings keyed by logical name.
        Tables, files and profiles merge by key across includes. A path
        inherits fields it does not set from its declared storage profile.
        A keyed entry takes its name from the key. A profile may supply path
        defaults such as format and options, while the path supplies its URI.

        Raises:
            ConfigError: If storage is missing or invalid, including an invalid
                inherited AWS setting, keyed entry or path profile.
        """
        raw = self.context.section(ConfigSection.STORAGE, dict)
        dynamodb = raw.get("dynamodb")
        if isinstance(dynamodb, Mapping):
            raw["dynamodb"] = AwsClientConfig.inherit(self.context, dynamodb, "storage.dynamodb")
        return _convert_storage(normalise_storage_section(raw), self.context.environment)

    def parse_observability(self) -> ETLObservabilityConfig:
        """Resolve observability, using defaults for an absent section.

        Raises:
            ConfigError: If the written observability section is invalid.
        """
        return self.context.section_or_default(
            ConfigSection.OBSERVABILITY,
            ETLObservabilityConfig,
            ETLObservabilityConfig(),
        )


def config_dir(path: str) -> Path:
    """Return the directory the relative paths of a config resolve against.

    Args:
        path: Local path or cloud URI of the YAML file, or a config directory.

    Returns:
        A config directory itself, the absolute directory holding a local
        file, or the working directory
        for a cloud URI, which has no local directory of its own.
    """
    if is_cloud_path(path):
        return Path.cwd().resolve()
    resolved = Path(path).resolve()
    return resolved if resolved.is_dir() else resolved.parent


def _convert_storage(raw: dict[str, Any], environment: Environment) -> StorageConfig:
    """Convert the normalised ``storage:`` section leniently.

    Args:
        raw: Normalised ``storage:`` section.
        environment: The environment the configuration serves.

    Returns:
        The bound :class:`StorageConfig`.

    Raises:
        loom.core.config.ConfigError: When the section fails validation.
    """
    try:
        return convert_config(raw, StorageConfig, strict=False, environment=environment)
    except msgspec.ValidationError as exc:
        raise ConfigError(
            f"Config section {ConfigSection.STORAGE.value!r} failed validation as "
            f"{StorageConfig.__name__!r}: {exc}"
        ) from exc
