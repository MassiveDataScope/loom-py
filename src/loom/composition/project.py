"""The project an application composes from: its configuration, environment and code."""

from __future__ import annotations

import dataclasses
import functools
import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final, TextIO, TypeVar

from loom.composition.application import Application
from loom.composition.event import CompositionEvent, CompositionKey
from loom.composition.phases import Composition, PhaseClock
from loom.composition.recipe import ServiceRuntime
from loom.connections.aws import AwsSecretReader
from loom.core.authz.policy import AUTHZ_ENTRY_POINT_GROUP, AuthzPolicy
from loom.core.checks import CheckRun, CheckScope, DeployReport
from loom.core.config import ConfigContext, ConfigError, ConfigResolver, ConfigSection
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.config.keys import FASTAPI_ENTRY, INTERPOLATION
from loom.core.config.loader import convert_section
from loom.core.config.secrets import SecretCatalog
from loom.core.discovery.scanner import PackageScanner
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.declared_observers import check_written_execution_observers
from loom.core.engine.errors import CompilationError
from loom.core.environment import Environment, select_config_sources
from loom.core.job.config import JobShutdown
from loom.core.locator import DEFAULT_CODE_PATH, add_code_path
from loom.core.log_names import LogField
from loom.core.model.introspection import ModelKeys
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import StoreCatalog
from loom.core.stores.sql import SqlConfig

if TYPE_CHECKING:
    from loom.composition.recipe import Runtime
    from loom.core.discovery.base import AppComponents


_log = logging.getLogger(__name__)

T = TypeVar("T")


def _fastapi() -> Runtime[object]:
    from loom.http.fastapi.runtime import FastAPIRuntime

    return FastAPIRuntime()


def _lambda(service: str | None = None) -> Runtime[object]:
    from loom.serverless.aws.lambda_.handler import LambdaRuntime

    return LambdaRuntime(service=service)


_BUILTIN_ENTRIES: Final[Mapping[str, Callable[[], Runtime[object]]]] = {
    FASTAPI_ENTRY: _fastapi,
    "lambda": _lambda,
}


@dataclass(frozen=True, kw_only=True)
class _Declaration:
    """What a loaded configuration declares before any plugin resolves.

    The step of :meth:`Project.load` before the entry points are read. Decoding
    it puts the application's code directory on ``sys.path`` (once; a directory
    that does not exist is left out), so the entry points read afterwards
    include the ones that directory registers.
    """

    loaded: LoadedConfig
    app: AppConfig
    observability_config: ObservabilityConfig
    code_path: Path

    @classmethod
    def decode(cls, loaded: LoadedConfig, *, code_path: str | None) -> _Declaration:
        """Decode the ``observability`` and ``app`` sections, then add the code directory.

        Raises:
            ConfigError: When either section is invalid.
        """
        observability_config = ObservabilityConfig.from_context(loaded.config)
        app = AppConfig.from_config(loaded.config)
        return cls(
            loaded=loaded,
            app=app,
            observability_config=observability_config,
            code_path=add_code_path(
                code_path if code_path is not None else app.code_path, loaded.config_root
            ),
        )

    def project(
        self, *, installed: InstalledEntryPoints, log_stream: TextIO | None = None
    ) -> Project:
        """The project of this declaration, its observability configured."""
        loaded = self.loaded
        return Project(
            config=loaded.config,
            environment=loaded.environment,
            code_path=self.code_path,
            config_root=loaded.config_root,
            app=self.app,
            observability=Observability.from_config(
                self.observability_config,
                environment=loaded.environment,
                service_name=self.app.name,
                service_version=self.app.version,
                log_stream=log_stream,
            ),
            observability_config=self.observability_config,
            installed=installed,
        )


@dataclass(frozen=True, kw_only=True)
class Project:
    """What an application declares: configuration, environment and code, not yet composed.

    Args:
        config: Loaded configuration, overrides applied.
        environment: Environment resolved once for the whole application.
        code_path: Application code directory, already on ``sys.path``.
        config_root: Directory of the first configuration file.
        app: The ``app`` keys every entry point reads.
        observability: Logging, tracing and metrics, configured before
            anything else can fail.
        observability_config: The ``observability`` section *observability*
            was built from; a runtime reads its own keys there.
        installed: The entry points plugins resolve from.
    """

    config: ConfigContext
    environment: Environment
    code_path: Path
    config_root: Path
    app: AppConfig
    observability: Observability
    observability_config: ObservabilityConfig
    installed: InstalledEntryPoints = field(compare=False, repr=False)

    @classmethod
    def load(
        cls,
        *config_paths: str,
        config_dir: str | None = None,
        environment: Environment | str | None = None,
        code_path: str | None = None,
        resolvers: Sequence[ConfigResolver] = (),
        caller: str = "Project.load",
        installed: InstalledEntryPoints | None = None,
        service: str | None = None,
    ) -> Project:
        """Load the configuration, environment and code an application composes from.

        ``app.code_path`` joins ``sys.path`` before the entry points are read, so
        the default read includes the ones that directory registers.

        Args:
            *config_paths: See :func:`~loom.composition.create_app`.
            config_dir: See :func:`~loom.composition.create_app`.
            environment: See :func:`~loom.composition.create_app`.
            code_path: See :func:`~loom.composition.create_app`.
            resolvers: See :func:`~loom.composition.create_app`.
            caller: Entry point named when the paths are invalid. Loom's own entry
                points pass their name; callers leave the default.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.
            service: The service the process serves, by its name under
                ``services``: only its secrets open, from the first section
                read on. The one ``app.entry`` names when omitted.

        Returns:
            The loaded project.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        loaded = LoadedConfig.from_sources(
            *select_config_sources(config_paths, config_dir, caller=caller),
            environment=environment,
            resolvers=resolvers,
            secret_reader=AwsSecretReader(),
            service=service,
        )
        declaration = _Declaration.decode(loaded, code_path=code_path)
        if installed is None:
            installed = InstalledEntryPoints.read()
        return declaration.project(installed=installed)

    @classmethod
    def from_loaded(
        cls,
        loaded: LoadedConfig,
        *,
        installed: InstalledEntryPoints,
        code_path: str | None = None,
        log_stream: TextIO | None = None,
    ) -> Project:
        """The project start-up composes from *loaded*: placeholders resolve as they are read.

        Args:
            loaded: Configuration, environment and configuration root, as loaded.
            installed: The entry points plugins resolve from.
            code_path: See :func:`~loom.composition.create_app`.
            log_stream: Where loom's log handler writes; stdout when omitted.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        return _Declaration.decode(loaded, code_path=code_path).project(
            installed=installed, log_stream=log_stream
        )

    @classmethod
    def as_written(
        cls,
        *config_paths: str,
        config_dir: str | None = None,
        environment: Environment | str | None = None,
        installed: InstalledEntryPoints | None = None,
    ) -> Project:
        """Load the project of the configuration as written, for ``loom check``.

        Builds no observability and decodes ``app`` without resolving a
        placeholder; ``app.code_path`` must be a literal path, and it joins
        ``sys.path`` so the modules of ``checks.modules`` import as they do at
        start-up. Applies the rules start-up applies before composing: the
        ``app`` rules of :meth:`AppConfig.reject_misdeclared` and the installed
        backend of every declared store, whose ``backend`` key is the one read
        that can resolve a placeholder.

        Args:
            *config_paths: See :func:`~loom.composition.create_app`.
            config_dir: See :func:`~loom.composition.create_app`.
            environment: See :func:`~loom.composition.create_app`.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.

        Raises:
            ConfigError: When the configuration does not load, breaks an ``app``
                rule, ``app.code_path`` is not a literal path, a declared store's
                backend is unknown or not installed, ``secrets`` is invalid, or
                the ``app`` section does not convert.
        """
        loaded = LoadedConfig.from_sources(
            *select_config_sources(config_paths, config_dir, caller="loom check"),
            environment=environment,
            secret_reader=AwsSecretReader(),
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
        SecretCatalog.from_document(ctx.document())
        return cls(
            config=ctx,
            environment=loaded.environment,
            code_path=code_path,
            config_root=loaded.config_root,
            app=convert_section(
                ctx.raw(ConfigSection.APP),
                ConfigSection.APP,
                AppConfig,
                environment=ctx.environment,
            ),
            observability=Observability.noop(),
            observability_config=ObservabilityConfig(),
            installed=installed,
        )

    def check(self, *, excluded: Collection[str] = ()) -> DeployReport:
        """Run every deploy check and written-configuration rule, whatever the environment.

        Composes nothing and connects to nothing. On ``Project.as_written(...)``
        the checks read the configuration as written; on another project they
        judge what that project decoded. The check packages installed under the
        ``loom.deploy_checks`` entry-point group run for the paths the
        configuration declares; ``app.rest`` always runs when ``app.entry`` is
        ``fastapi``. Under the same scope, the report warns about required
        ``app.entry_points`` groups with no installed entry point.

        Args:
            excluded: Configuration paths whose checks the process does not
                run, such as ``"app.rest"`` for a process serving no HTTP.

        Returns:
            The findings, and the paths checked and skipped.

        Raises:
            ConfigError: When the ``checks`` section or ``jobs.shutdown`` is
                invalid, a REST declaration start-up would refuse, an entry of
                ``observability.execution_observers`` is not an execution
                observer, or the section of a discovered ``ConfiguredInstaller``
                is missing or invalid, as at start-up, a discovered model's
                business key names a store-filled field, or a discovered use case
                or job does not compile.
        """
        report = self.check_run.run(CheckScope.declared_by(self.config, excluded=excluded))
        self.discovered.check_installers(self.config)
        for model in self.discovered.models:
            ModelKeys.business_key(model)
        self._check_use_cases()
        JobShutdown.check_written(self.config)
        check_written_execution_observers(self.config)
        return report

    def _check_use_cases(self) -> None:
        """Compile every use case and job start-up compiles.

        Raises:
            ConfigError: When one does not compile.
        """
        compiler = UseCaseCompiler()
        for component in self.discovered.compilables:
            try:
                compiler.compile(component)
            except CompilationError as exc:
                raise ConfigError(str(exc)) from exc

    def for_startup(self, *, log_stream: TextIO | None = None) -> Project:
        """A new project start-up composes from this one's configuration, observability included.

        Same configuration object, environment, entry points and code
        directory; its own scan. Placeholders resolve as they are read, so
        composing it needs the deployment's credentials.

        Args:
            log_stream: Where loom's log handler writes; stdout when omitted.

        Raises:
            ConfigError: When the configuration is incomplete or invalid.
        """
        loaded = LoadedConfig(
            config=self.config, environment=self.environment, config_root=self.config_root
        )
        return Project.from_loaded(
            loaded, installed=self.installed, code_path=str(self.code_path), log_stream=log_stream
        )

    @functools.cached_property
    def authz_policy(self) -> AuthzPolicy | None:
        """Cache the first authorization policy during serial startup.

        Return None when the project declares no authorization entry.

        Raises:
            TypeError: When the entry's object or factory result is not an AuthzPolicy.
        """
        entry = next(iter(self.installed.in_group(AUTHZ_ENTRY_POINT_GROUP)), None)
        if entry is None:
            return None
        loaded: object = entry.load()
        policy = loaded() if callable(loaded) else loaded
        if not isinstance(policy, AuthzPolicy):
            raise TypeError("an authz entry point does not provide an AuthzPolicy")
        return policy

    @functools.cached_property
    def check_run(self) -> CheckRun:
        """The deploy-check run of this composition; its check sets read :attr:`discovered`."""
        return CheckRun(self.config, self.installed, self.environment, scan=lambda: self.discovered)

    @functools.cached_property
    def discovered(self) -> AppComponents:
        """What the scan of ``app.packages`` found, with the ``app.agents`` globs; scanned once.

        Raises:
            ConfigError: When a package cannot be scanned.
        """
        return PackageScanner(
            self.app.packages, entry_points=self.app.entry_points, installed=self.installed
        ).discover(agents=self.app.agents)

    @functools.cached_property
    def sql_config(self) -> SqlConfig | None:
        """The ``sql:`` section, decoded once for every reader; ``None`` when absent.

        Raises:
            ConfigError: When the section is invalid or holds a retired key.
        """
        return SqlConfig.declared_in(self.config)

    @functools.cached_property
    def catalog(self) -> StoreCatalog:
        """The stores ``stores`` declares, loaded once for the whole composition.

        Raises:
            ConfigError: When the store catalog does not load, a retired
                persistence key or a connection-only ``stores.default`` included.
        """
        return StoreCatalog.from_config(self.config, installed=self.installed)

    @functools.cached_property
    def secrets(self) -> SecretCatalog:
        """The secrets ``secrets`` declares, read once as written.

        Raises:
            ConfigError: When ``secrets`` is invalid.
        """
        return self.config.secrets

    def compose(
        self,
        runtime: Runtime[object],
    ) -> Application:
        """Compose the application *runtime* asks for, without mounting a transport.

        Opens nothing: building a backend creates its engine or client, not a
        connection. The application of a
        :class:`~loom.composition.ServiceRuntime` opens the secrets of the
        service it serves: on this project's configuration when it opens those
        already, else on a copy of the project whose configuration is fixed on
        them, so this project's grant never changes. Another runtime composes
        on this project's configuration.
        :meth:`Application.check` and :meth:`Application.running`
        are what reach the outside. Logs one ``loom.composition.application_composed`` info
        event with the milliseconds of each phase.

        Args:
            runtime: Whose recipe to compose.

        Returns:
            The composed, closed application.

        Raises:
            ConfigError: When a package in ``app.packages`` cannot be scanned,
                ``secrets`` is invalid or does not declare a secret the
                runtime's service lists,
                a model belongs to a store the catalog does not serve, or the
                store section is invalid, or a job transport cannot be built, or two
                resources share a ``kind:name`` or a readiness key.
            JoinedAutocommitStore: When a use case declares ``Joined`` on a store
                that cannot roll back.
            UncomposedWriteStore: When a use case or job writes to a store with
                no unit of work.
            DeployCheckError: When a deploy check of level error fails in a
                deployed environment.
            ReservedBindingError: When an installer binds a framework-owned key.
        """
        clock = PhaseClock()
        served = self._serving(runtime.service) if isinstance(runtime, ServiceRuntime) else self
        clock.lap("scan", served.discovered)
        recipe = runtime.recipe(served)
        if not recipe.lenient:
            served.check_run.enforce(recipe.check_scope)
        clock.lap("plan", recipe)
        application = Composition(project=served, recipe=recipe, clock=clock).application()
        _log.info(
            CompositionEvent.APPLICATION_COMPOSED,
            extra={
                LogField.USE_CASE_COUNT: len(recipe.discovered.use_cases),
                **{CompositionKey.PHASE_MS.of(phase): ms for phase, ms in clock.ms.items()},
                LogField.DURATION_MS: clock.total_ms,
            },
        )
        return application

    def _serving(self, service: str | None) -> Project:
        """This project with the configuration *service* opens its secrets in; one scan for both.

        ``app`` and ``observability`` decode again from the served
        configuration, and the observers and tracer are built again from it
        (:meth:`Observability.serving`), so no value read under another grant
        stays behind. In a deployed environment every secret the service
        names opens now, so a missing permission fails at start-up.

        Raises:
            ConfigError: As :meth:`ConfigContext.serving`, when either
                section is invalid, or when a secret of the service cannot be read.
            SecretFieldError: When either section reads a secret into a field
                that would hold it as plain text.
        """
        config = self.config.serving(service)
        if self.environment.is_deployed:
            config.open_granted_secrets()
        if config is self.config:
            return self
        observability_config = ObservabilityConfig.from_context(config)
        served = dataclasses.replace(
            self,
            config=config,
            app=AppConfig.from_config(config),
            observability=self.observability.serving(observability_config),
            observability_config=observability_config,
        )
        vars(served)["discovered"] = self.discovered
        return served

    def entry_runtime(self) -> Runtime[object]:
        """Build the runtime named by the application entry."""
        entry = self.app.entry
        if entry is None:
            raise ConfigError("create_app needs runtime= or app.entry")
        builtin = _BUILTIN_ENTRIES.get(entry)
        return builtin() if builtin is not None else _lambda(entry)

    def serve(
        self,
        runtime: Runtime[T],
    ) -> T:
        """Compose the application *runtime* asks for and mount its transport on it.

        Args:
            runtime: The transport, and how it wants the application composed.

        Returns:
            What *runtime* mounts: an ASGI app, a Celery app, a handler.

        Raises:
            ConfigError: As :meth:`compose`.
            DeployCheckError: As :meth:`compose`.
            ReservedBindingError: As :meth:`compose`.
        """
        return runtime.mount(self.compose(runtime))
