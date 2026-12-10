"""``loom check``: the configuration as written, and the deploy checks run on it."""

from __future__ import annotations

import functools
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TextIO

from loom.composition import phases
from loom.composition.project import Project
from loom.connections.resolvers import with_built_in_resolvers
from loom.core.checks import CheckScope, DeployReport, run_deploy_checks
from loom.core.composition_checks import CoreCompositionChecks
from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.config.keys import INTERPOLATION
from loom.core.config.loader import convert_section
from loom.core.discovery.base import AppComponents
from loom.core.engine.declared_observers import check_written_execution_observers
from loom.core.environment import Environment, select_config_sources
from loom.core.job.config import JobShutdown
from loom.core.locator import DEFAULT_CODE_PATH, add_code_path
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import StoreCatalog


@dataclass(frozen=True, kw_only=True)
class CheckedProject:
    """A configuration loaded as written, and the deploy checks run on it.

    Args:
        config: Loaded configuration, placeholders left unresolved.
        environment: Environment the overlay was picked for.
        report: Findings of the deploy checks, and the paths checked and skipped.
        config_root: Directory of the first configuration file.
        code_path: Application code directory, already on ``sys.path``.
        installed: The entry points the check sets were read from, shared by
            :attr:`project` and :meth:`startup_project`.
    """

    config: ConfigContext
    environment: Environment
    report: DeployReport
    config_root: Path
    code_path: Path
    installed: InstalledEntryPoints = field(compare=False, repr=False)

    @classmethod
    def load(
        cls,
        *config_paths: str,
        config_dir: str | None = None,
        environment: Environment | str | None = None,
        excluded: Collection[str] = (),
        installed: InstalledEntryPoints | None = None,
    ) -> CheckedProject:
        """Load the configuration as written and run every deploy check, whatever the environment.

        Composes nothing, connects to nothing, builds no observability and
        resolves no placeholder; loom's checks read keys as written. It applies
        the structural rules start-up applies: the ``app`` rules of
        :meth:`AppConfig.reject_misdeclared` and the installed backend of every
        declared store. ``app.code_path`` joins ``sys.path`` and ``checks.modules``
        import from it. The check packages installed under the
        ``loom.deploy_checks`` entry-point group run for the paths the
        configuration declares; ``app.rest`` always runs when ``app.entry`` is ``fastapi``.
        The report also holds what the composition finds from the installed entry
        points (``CoreCompositionChecks``), under the same scope.

        Args:
            *config_paths: See :func:`~loom.composition.create_app`.
            config_dir: See :func:`~loom.composition.create_app`.
            environment: See :func:`~loom.composition.create_app`.
            excluded: Configuration paths whose checks the process does not
                run, such as ``"app.rest"`` for a process serving no HTTP.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.

        Returns:
            The loaded configuration with the findings and the silenced ids.

        Raises:
            ConfigError: When the configuration does not load, breaks an ``app``
                rule, declares a store whose backend is unknown or not
                installed, ``app.code_path`` is not a literal path, the
                ``checks`` section or ``jobs.shutdown`` is invalid, an entry of
                ``observability.execution_observers`` is not an execution observer, or the
                section of a discovered ``ConfiguredInstaller`` is missing or invalid, as at
                start-up.
        """
        loaded = LoadedConfig.from_sources(
            *select_config_sources(config_paths, config_dir, caller="loom check"),
            environment=environment,
            resolvers=with_built_in_resolvers(),
        )
        ctx = loaded.config
        AppConfig.reject_misdeclared(ctx)
        raw_code_path = ctx.raw(f"{ConfigSection.APP}.code_path", DEFAULT_CODE_PATH)
        if not isinstance(raw_code_path, str) or INTERPOLATION in raw_code_path:
            raise ConfigError(
                "app.code_path must be a literal path for loom check: a placeholder or a "
                "non-string value cannot name the directory its check modules import from"
            )
        code_path = add_code_path(raw_code_path, loaded.config_root)
        if installed is None:
            installed = InstalledEntryPoints.read()
        StoreCatalog.from_config(ctx, installed=installed).require_installed()
        checked = cls(
            config=ctx,
            environment=loaded.environment,
            report=run_deploy_checks(
                ctx,
                installed=installed,
                scope=CheckScope.declared_by(ctx, excluded=excluded),
                composition=CoreCompositionChecks(config=ctx, installed=installed).checks(),
            ),
            config_root=loaded.config_root,
            code_path=code_path,
            installed=installed,
        )
        phases.check_installers(ctx, checked.discovered.installers)
        JobShutdown.check_written(ctx)
        check_written_execution_observers(ctx)
        return checked

    def unknown_paths(self, paths: Iterable[str]) -> tuple[str, ...]:
        """Return the *paths* no installed check set and no declared configuration key matches."""
        known = {*self.report.checked, *(skipped.path for skipped in self.report.skipped)}
        return tuple(p for p in paths if p not in known and self.config.raw(p) is None)

    @functools.cached_property
    def project(self) -> Project:
        """The :class:`Project` of the configuration as written: nothing resolved, nothing observed.

        Raises:
            ConfigError: When the ``app`` section does not convert.
        """
        return Project(
            config=self.config,
            environment=self.environment,
            code_path=self.code_path,
            config_root=self.config_root,
            app=convert_section(self.config.raw(ConfigSection.APP), ConfigSection.APP, AppConfig),
            observability=Observability.noop(),
            observability_config=ObservabilityConfig(),
            installed=self.installed,
        )

    def startup_project(self, *, log_stream: TextIO | None = None) -> Project:
        """The :class:`Project` start-up composes from this configuration, observability included.

        Placeholders resolve as they are read, so composing it needs the
        deployment's credentials.

        Args:
            log_stream: Where loom's log handler writes; stdout when omitted.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        loaded = LoadedConfig(
            config=self.config, environment=self.environment, config_root=self.config_root
        )
        return Project.from_loaded(loaded, installed=self.installed, log_stream=log_stream)

    @property
    def discovered(self) -> AppComponents:
        """What the scan of ``app.packages``, as written, found; the project scans once.

        Raises:
            ConfigError: When a package cannot be scanned.
        """
        return self.project.discovered
