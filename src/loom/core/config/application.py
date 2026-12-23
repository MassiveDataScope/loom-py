"""The configuration an application loads: its files, in order, and the ``app`` keys.

:class:`LoadedConfig` is the one way loom loads an application's configuration,
for composition, the ETL and streaming runners and the schema tools alike;
:class:`AppConfig` holds the ``app`` keys every entry point reads.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import msgspec

from loom.core.config.context import ConfigContext
from loom.core.config.entry_points import EntryPointGroup
from loom.core.config.errors import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.config.resolver import ConfigResolver
from loom.core.config.secrets import SecretReader
from loom.core.environment import Environment, process_variables
from loom.core.locator import DEFAULT_CODE_PATH


class AppConfig(msgspec.Struct, kw_only=True):
    """The keys of ``app`` every entry point reads; a transport reads its own.

    ``packages`` and ``entry_points`` are what discovery scans, so what
    ``loom check`` sees: declare there every module holding installers, models
    and use cases. ``entry_points`` lists entry-point groups: the module of every
    installed entry point in each group is scanned like an ``app.packages``
    entry. Each item is a group name (required) or ``{group: <name>, optional: true}``.
    A required group no distribution provides is valid but start-up in a deployed
    environment and ``loom check`` warn with ``loom.discovery.W001``, so a typo in a
    group name stays visible; an optional one stays silent.
    """

    name: str
    version: str | None = None
    entry: str | None = None
    job_service: str | None = None
    code_path: str = DEFAULT_CODE_PATH
    packages: list[str] = msgspec.field(default_factory=list)
    entry_points: list[EntryPointGroup] = msgspec.field(default_factory=list)
    agents: list[str] = msgspec.field(default_factory=list)

    @classmethod
    def reject_misdeclared(cls, ctx: ConfigContext) -> None:
        """Fail on the ``app`` rules that hold before any key is resolved.

        Args:
            ctx: The application configuration.

        Raises:
            ConfigError: When ``app.name`` is missing (a ``${...}`` placeholder
                counts as written, none is resolved) or the removed ``app.discovery`` is
                declared.
        """
        if ctx.raw(f"{ConfigSection.APP}.name") is None:
            raise ConfigError(
                f"{ConfigSection.APP}.name is required: name the application once in the YAML; "
                "it labels the API, the worker and their metrics"
            )
        if ctx.raw("app.discovery") is not None:
            raise ConfigError("app.discovery is removed; declare app.packages and app.agents")

    @classmethod
    def from_config(cls, ctx: ConfigContext) -> AppConfig:
        """Read the ``app`` section of *ctx*, resolving its placeholders.

        Args:
            ctx: The application configuration.

        Returns:
            The validated keys.

        Raises:
            ConfigError: As :meth:`reject_misdeclared`, or when the section
                does not resolve or fails validation.
        """
        cls.reject_misdeclared(ctx)
        return ctx.section(ConfigSection.APP, cls)


@dataclass(frozen=True, kw_only=True)
class LoadedConfig:
    """The configuration of an application as its files and the environment give it.

    Args:
        config: Loaded configuration, overrides applied.
        environment: Environment resolved once for the whole application.
        config_root: Directory of the first configuration file.
    """

    config: ConfigContext
    environment: Environment
    config_root: Path

    @classmethod
    def from_sources(
        cls,
        *sources: str | os.PathLike[str],
        environment: Environment | str | None = None,
        resolvers: Sequence[ConfigResolver] = (),
        keyed_collections: Sequence[str] = (),
        service: str | None = None,
        secret_reader: SecretReader | None = None,
    ) -> LoadedConfig:
        """Load *sources* merged left to right, a later one winning, overrides applied last.

        A file or cloud URI loads alone; a directory loads ``base.yaml`` then
        the overlay of *environment*, if present. With no source, the directory
        :meth:`~loom.core.environment._ProcessVariables.resolve_config_dir` returns is loaded.

        Args:
            *sources: Configuration files, cloud URIs or directories, in merge order.
            environment: Environment picking the overlays, resolved like
                :meth:`~loom.core.environment.Environment.resolve` when ``None``.
            resolvers: Resolvers for ``${name:key}`` placeholders, registered as
                given.
            keyed_collections: Dotted paths of the collections merged by key.
            service: The service the process serves, whose secrets alone open;
                the one ``app.entry`` names when ``None`` (see
                :meth:`~loom.core.config.ConfigContext.for_application`).
            secret_reader: Fetches the secrets kept in ``ssm`` and
                ``secretsmanager`` when they are revealed; loom's entry points
                pass :class:`~loom.connections.aws.AwsSecretReader`.

        Raises:
            ConfigError: When a source is missing, a directory has no
                ``base.yaml`` or the configuration is invalid.
        """
        resolved = Environment.resolve(environment)
        files = [
            file
            for source in sources or (process_variables.resolve_config_dir(),)
            for file in resolved.config_source_paths(source)
        ]
        return cls(
            config=ConfigContext.for_application(
                *files,
                resolvers=resolvers,
                keyed_collections=keyed_collections,
                environment=resolved,
                service=service,
                secret_reader=secret_reader,
            ),
            environment=resolved,
            config_root=Path(files[0]).resolve().parent,
        )


__all__ = ["AppConfig", "LoadedConfig"]
