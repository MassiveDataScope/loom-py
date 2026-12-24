"""Deploy checks: settings that are unsafe once an application serves real traffic.

A check is a function of the loaded configuration registered under a stable
id ``<area>.<E|W><nnn>``; loom's own areas start with ``loom.``
(``loom.rest.E001``). The letter is the level: ``E`` fails startup, ``W`` is
logged. A check returns a :class:`Finding` when the configuration is unsafe,
``None`` otherwise::

    @deploy_check("billing.invoices.W001")
    def _no_test_gateway(config: ConfigContext) -> Finding | None:
        if config.section_or_default("billing.gateway", str, "") != "sandbox":
            return None
        return Finding(message="billing uses the sandbox gateway", hint="set billing.gateway")

A check registers in a :class:`CheckSet`. Each ``loom.deploy_checks``
entry point targets a ``CHECKS`` set and is named by the dotted configuration
path whose settings its checks judge (``"observability.log"``, ``storage``,
``stores``, ``"stores.settings.cursors"``, ``"app.rest"``); a package that ships checks
registers there too. A set is imported only when the process uses its path:
the path is declared in the configuration or the process requires it, and the
process does not leave it out (:class:`CheckScope`). A third-party module a
used set needs that is not installed is a :class:`~loom.core.config.errors.ConfigError`,
never a finding, so it cannot be silenced. An application lists the modules
holding its own checks under ``checks.modules``; they register in
:data:`DEPLOY_CHECKS`, which always runs, so the same checks run at startup
and in ``loom check --deploy``.

The application factories call :meth:`CheckRun.enforce`, which runs the
checks only in a deployed environment. ``loom check --deploy`` calls
:meth:`CheckRun.run` through ``Project.check`` in any environment.
A check that needs the installed entry points registers with
:meth:`CheckSet.register_run_check` and receives the run. A set whose checks
read something once, such as the routes the REST declarations serve, names a
preparer (``CheckSet(prepare=...)``); a process that already read it hands it
over on its :class:`CheckScope`, so it is not read twice.
An id listed under ``checks.silenced`` in the configuration does not run, and
enforcing logs a warning naming every silenced id. This module's logger has
its own WARNING level, so a quieter parent does not hide these warnings.
"""

from __future__ import annotations

import importlib
import logging
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from functools import cached_property
from itertools import groupby
from operator import attrgetter
from typing import TYPE_CHECKING, Any, Final, Protocol

import msgspec

from loom.core.config.context import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.config.keys import FASTAPI_ENTRY, INTERPOLATION, ConfigSection
from loom.core.environment import Environment
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.log_names import LogEvent, LogField, LogKey, ValueKind
from loom.core.plugins.entrypoints import InstalledEntryPoints, MissingDependency

if TYPE_CHECKING:
    from importlib.metadata import EntryPoint

    from loom.core.discovery.base import AppComponents

_logger = logging.getLogger(__name__)
_logger.setLevel(logging.WARNING)


class ChecksEvent(LogEvent):
    """What the deploy checks log at startup."""

    DEPLOY_SKIPPED = "loom.checks.deploy_skipped"
    DEPLOY_SILENCED = "loom.checks.deploy_silenced"
    DEPLOY_WARNED = "loom.checks.deploy_warned"


class ChecksKey(LogKey):
    """The fields of a deploy check record."""

    ID = "loom.checks.id"
    IDS = "loom.checks.ids", ValueKind.ARRAY
    MESSAGE = "loom.checks.message"


CHECK_ID: Final = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)*\.[EW]\d{3}")
"""Shape of a check id: a dotted area, then ``E`` or ``W`` and three digits."""

SILENCED_KEY: Final = "checks.silenced"
"""Configuration key listing the check ids accepted on purpose."""

DEPLOY_CHECKS_GROUP: Final = "loom.deploy_checks"
"""Entry-point group whose entries name a configuration path and target its :class:`CheckSet`."""

CHECK_ONLY_PATHS: Final = frozenset({ConfigSection.STORAGE.value})
"""Paths judged by ``loom check`` alone: start-up compiles only the pipeline it launches."""

_HTTP_SOURCE: Final = "http"

MODULES_KEY: Final = "checks.modules"
"""Configuration key listing the modules that register the application's checks."""


class CheckLevel(StrEnum):
    """Severity of a deploy check, given by the letter of its id."""

    ERROR = "error"
    WARNING = "warning"


@dataclass(frozen=True)
class Finding:
    """What a check found unsafe, and how to fix it.

    Attributes:
        message: The unsafe setting, naming its configuration key.
        hint: The change that makes it safe.
    """

    message: str
    hint: str


@dataclass(frozen=True)
class CheckResult:
    """A finding reported under the id of the check that made it.

    Attributes:
        id: Stable id of the check.
        message: The unsafe setting, naming its configuration key.
        hint: The change that makes it safe.
    """

    id: str
    message: str
    hint: str

    @property
    def level(self) -> CheckLevel:
        """Level of the check, read from the letter of its id."""
        return CheckLevel.ERROR if self.id.rsplit(".", 1)[1][0] == "E" else CheckLevel.WARNING

    def describe(self) -> str:
        """Return ``<id>: <message> Hint: <hint>`` on one line."""
        return f"{self.id}: {self.message} Hint: {self.hint}"


DeployCheck = Callable[["ConfigContext"], Finding | None]
"""A check: the loaded configuration in, a :class:`Finding` or ``None`` out."""

RunCheck = Callable[["CheckRun"], Finding | None]
"""A check of the run, returning a :class:`Finding` or ``None``."""

Prepare = Callable[["CheckRun"], tuple[object, ...]]
"""What a check set reads once for its checks; it raises ConfigError when that does not compose."""


class Scan(Protocol):
    """Reads what the scan of ``app.packages`` found; it raises ConfigError when a package fails."""

    def __call__(self) -> AppComponents: ...


class SkipReason(StrEnum):
    """Why the deploy checks of a configuration path did not run."""

    NOT_DECLARED = "not declared"
    EXCLUDED = "left out by the process"


@dataclass(frozen=True)
class SkippedCheck:
    """The checks of a configuration path left out of a run.

    Attributes:
        path: Configuration path the checks validate.
        reason: Why they did not run.
    """

    path: str
    reason: SkipReason

    def describe(self) -> str:
        """Return ``<path> (<reason>)``."""
        return f"{self.path} ({self.reason})"


@dataclass(frozen=True)
class CheckScope:
    """Which configuration paths a process runs the checks of.

    Attributes:
        required: Paths the process uses even when the configuration does not
            declare them: a FastAPI process serves ``app.rest`` with its defaults.
        excluded: Paths the process never uses: a worker serves no ``app.rest``.
        prepared: By check set, what the process already read for that set's
            checks, so its preparer does not read it again; empty for ``loom check``.
    """

    required: frozenset[str] = frozenset()
    excluded: frozenset[str] = frozenset()
    prepared: Mapping[CheckSet, tuple[object, ...]] = field(default_factory=dict, compare=False)

    @classmethod
    def without_rest(cls) -> CheckScope:
        """Return the scope of a process that serves no HTTP."""
        return cls(excluded=frozenset({ConfigSection.APP_REST}))

    @classmethod
    def declared_by(cls, config: ConfigContext, *, excluded: Iterable[str] = ()) -> CheckScope:
        """Return the scope of the process *config* declares, for ``loom check``.

        The process serves HTTP, so it requires ``app.rest``, when ``app.entry``
        is ``fastapi`` or a service has an ``http`` trigger; start-up requires it
        for the same configurations.

        Args:
            config: The configuration, read as written.
            excluded: Paths the caller leaves out.
        """
        http_service = bool(cls.http_triggers(config))
        serves = config.raw(f"{ConfigSection.APP}.entry") == FASTAPI_ENTRY or http_service
        return cls(
            required=frozenset({ConfigSection.APP_REST}) if serves else frozenset(),
            excluded=frozenset(excluded),
        )

    @staticmethod
    def http_triggers(config: ConfigContext) -> dict[str, Mapping[str, Any]]:
        """The trigger of each http service ``services`` writes, by service name."""
        return {
            name: trigger
            for name, trigger in CheckScope.written_triggers(config).items()
            if trigger.get("source") == _HTTP_SOURCE
        }

    @staticmethod
    def written_triggers(config: ConfigContext) -> dict[str, Mapping[str, Any]]:
        """The trigger of each service ``services`` writes, by service name."""
        services = config.raw(ConfigSection.SERVICES, {})
        declared = services.items() if isinstance(services, dict) else ()
        return {
            name: service["trigger"]
            for name, service in declared
            if isinstance(service, dict) and isinstance(service.get("trigger"), dict)
        }

    def skip_reason(self, path: str, config: ConfigContext) -> SkipReason | None:
        """Say why the checks of *path* do not run.

        Args:
            path: Configuration path the checks validate.
            config: Loaded configuration, read as written.

        Returns:
            ``None`` when the process uses *path*.
        """
        if path in self.excluded:
            return SkipReason.EXCLUDED
        if path in self.required or config.raw(path) is not None:
            return None
        return SkipReason.NOT_DECLARED


UNSCOPED: Final = CheckScope()
"""The scope of a process that requires and leaves out nothing."""


class CheckSet:
    """Deploy checks by id, in registration order.

    Args:
        prepare: Reads, once per run, what the checks of the set ask the run
            for with :meth:`CheckRun.prepared_for`; it runs whether or not they
            are silenced. ``None`` when the checks read nothing beforehand.
    """

    def __init__(self, *, prepare: Prepare | None = None) -> None:
        self._checks: dict[str, RunCheck] = {}
        self.prepare = prepare

    def register_run_check(self, check_id: str) -> Callable[[RunCheck], RunCheck]:
        """Return a decorator registering a check that receives the run.

        Raises:
            InvalidValue: When *check_id* is invalid or already registered. The
                decorator also raises if the id is taken before it is applied.
        """
        if CHECK_ID.fullmatch(check_id) is None:
            raise InvalidValue(
                "a check id must look like '<area>.<E|W><nnn>', e.g. 'loom.rest.E001'"
            )

        def require_available() -> None:
            if check_id in self._checks:
                raise InvalidValue("a deploy check id is already registered")

        require_available()

        def _register(check: RunCheck) -> RunCheck:
            require_available()
            self._checks[check_id] = check
            return check

        return _register

    def register(self, check_id: str) -> Callable[[DeployCheck], DeployCheck]:
        """Return a decorator registering a check of the configuration under *check_id*.

        Raises:
            InvalidValue: As in :meth:`register_run_check`.
        """
        store = self.register_run_check(check_id)

        def _register(check: DeployCheck) -> DeployCheck:
            store(lambda run: check(run.config))
            return check

        return _register

    def items(self) -> tuple[tuple[str, RunCheck], ...]:
        """Return the registered ids with their run checks, in registration order."""
        return tuple(self._checks.items())

    def add_to(self, checks: dict[str, RunCheck]) -> None:
        """Merge this set's checks into *checks*.

        Raises:
            InvalidValue: When an id is already in *checks*, registered by another set.
        """
        for check_id, check in self._checks.items():
            if check_id in checks:
                raise InvalidValue("a deploy check id is registered by two check sets")
            checks[check_id] = check


DEPLOY_CHECKS: Final = CheckSet()
"""The application's checks, fed by ``checks.modules``; always run."""

deploy_check: Final = DEPLOY_CHECKS.register
"""Decorator registering a check in :data:`DEPLOY_CHECKS` under an id."""


@dataclass(frozen=True)
class InstalledChecks:
    """The :class:`CheckSet` one ``loom.deploy_checks`` entry point targets.

    Args:
        entry: The entry point; its name is the configuration path it validates.
    """

    entry: EntryPoint

    @property
    def path(self) -> str:
        """Configuration path the checks validate."""
        return self.entry.name

    def load(self) -> CheckSet:
        """Import the set the entry point targets.

        Returns:
            The set.

        Raises:
            ModuleNotFoundError: When the missing module belongs to loom.
            ConfigError: When a third-party module the set needs is not
                installed, naming the path, the module and the extras.
        """
        try:
            loaded: CheckSet = self.entry.load()
        except ModuleNotFoundError as exc:
            missing = MissingDependency.from_import_error(exc, self.entry)
            if missing is None:
                raise
            dist = self.entry.dist
            owner = self.entry.module if dist is None else f"{self.entry.module}, {dist.name}"
            raise ConfigError(
                f"{self.path} is used but its deploy checks ({owner}) {missing.describe()}, "
                f"or pass --skip {self.path} for a process that does not use it"
            ) from exc
        return loaded


@dataclass(frozen=True)
class DeployReport:
    """Outcome of one run of the deploy checks.

    Attributes:
        results: Every finding, in registration order of its check.
        silenced: Ids listed under ``checks.silenced``, in configuration order.
        checked: Configuration paths whose checks ran.
        skipped: Configuration paths whose checks did not run.
    """

    results: tuple[CheckResult, ...]
    silenced: tuple[str, ...]
    checked: tuple[str, ...] = ()
    skipped: tuple[SkippedCheck, ...] = ()

    @property
    def errors(self) -> tuple[CheckResult, ...]:
        """The findings that fail startup."""
        return tuple(r for r in self.results if r.level is CheckLevel.ERROR)

    @property
    def warnings(self) -> tuple[CheckResult, ...]:
        """The findings that are logged."""
        return tuple(r for r in self.results if r.level is CheckLevel.WARNING)

    def lines(self, environment: Environment) -> tuple[str, ...]:
        """The report as printed lines: environment, scope, each finding, then the totals."""
        scope = (
            (f"checked: {', '.join(self.checked)}" if self.checked else None),
            (f"skipped: {', '.join(s.describe() for s in self.skipped)}" if self.skipped else None),
            (f"silenced: {', '.join(self.silenced)}" if self.silenced else None),
        )
        return (
            f"environment: {environment}",
            *(line for line in scope if line is not None),
            *(f"{result.level.upper()} {result.describe()}" for result in self.results),
            f"{len(self.errors)} error(s), {len(self.warnings)} warning(s)",
        )


@dataclass(frozen=True)
class _Selection:
    """The checks a run executes, the sets they come from, and the paths it checks or skips."""

    checks: dict[str, RunCheck]
    sets: tuple[CheckSet, ...]
    checked: tuple[str, ...]
    skipped: tuple[SkippedCheck, ...]

    @classmethod
    def choose(cls, run: CheckRun, scope: CheckScope) -> _Selection:
        """Load the installed sets *scope* uses, then add the application's set.

        Raises:
            ModuleNotFoundError: When a used set misses a module of loom.
            ConfigError: When a used set misses a third-party module.
            InvalidValue: When two sets register one check id.
        """
        checks: dict[str, RunCheck] = {}
        used: list[CheckSet] = []
        checked: list[str] = []
        skipped: list[SkippedCheck] = []
        entries = (InstalledChecks(entry) for entry in run.installed.in_group(DEPLOY_CHECKS_GROUP))
        path_of = attrgetter("path")
        for path, sets in groupby(sorted(entries, key=path_of), key=path_of):
            reason = scope.skip_reason(path, run.config)
            if reason is not None:
                skipped.append(SkippedCheck(path, reason))
                continue
            checked.append(path)
            for entry in sets:
                loaded = entry.load()
                loaded.add_to(checks)
                used.append(loaded)
        run.application.add_to(checks)
        used.append(run.application)
        return cls(
            checks=checks,
            sets=tuple(dict.fromkeys(used)),
            checked=tuple(checked),
            skipped=tuple(skipped),
        )

    def prepared(self, run: CheckRun, scope: CheckScope) -> dict[CheckSet, tuple[object, ...]]:
        """What each used set read: the scope's, else its preparer's.

        Raises:
            ConfigError: When a preparation is refused.
        """
        read = {
            checks: checks.prepare(run)
            for checks in self.sets
            if checks.prepare is not None and checks not in scope.prepared
        }
        return {**read, **scope.prepared}


class DeployCheckError(ConfigError):
    """Raised at startup when a deploy check of level error has a finding.

    Args:
        environment: Environment the checks ran in.
        results: The error findings.
    """

    def __init__(self, environment: Environment, results: Iterable[CheckResult]) -> None:
        self.environment = environment
        self.results = tuple(results)
        lines = "\n".join(f"  {result.describe()}" for result in self.results)
        super().__init__(
            f"deploy checks failed in the {str(environment)!r} environment:\n{lines}\n"
            f"Deploy checks run in every environment but local and test; "
            f"{ENVIRONMENT_VARIABLE} unset means production. For local work set "
            f"{ENVIRONMENT_VARIABLE}={Environment.LOCAL.value}. To accept a "
            f"finding on purpose, list its id under {SILENCED_KEY}."
        )


class ChecksConfig(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``checks`` section as written: silences and modules are literals."""

    silenced: tuple[str, ...] = ()
    modules: tuple[str, ...] = ()

    @classmethod
    def written(cls, config: ConfigContext) -> ChecksConfig:
        """Decode the written checks section.

        Raises:
            ConfigError: When the section contains placeholders or invalid values.
        """
        raw = config.raw("checks", {})
        if INTERPOLATION in repr(raw):
            raise ConfigError(
                "the checks section holds a placeholder; silenced ids and check modules "
                "are written literally, where they are reviewed"
            )
        try:
            return msgspec.convert(raw, cls)
        except msgspec.ValidationError as exc:
            raise ConfigError(f"the checks section is invalid: {exc}") from exc

    def import_modules(self) -> None:
        """Import each listed module.

        Raises:
            ConfigError: When a listed module fails to import.
        """
        for module in self.modules:
            try:
                importlib.import_module(module)
            except Exception as exc:
                raise ConfigError(
                    f"{MODULES_KEY} entry {module!r} cannot be imported: {exc}"
                ) from exc

    def silenced_ids(self) -> tuple[str, ...]:
        """Return the written silenced ids.

        Raises:
            ConfigError: When an id is outside the check id scheme.
        """
        for entry in self.silenced:
            if CHECK_ID.fullmatch(entry) is None:
                raise ConfigError(
                    f"{SILENCED_KEY} entry {entry!r} is not a check id like 'loom.rest.E001'"
                )
        return self.silenced


@dataclass(frozen=True)
class CheckRun:
    """One deploy-check run and the inputs available to its checks.

    Attributes:
        config: Loaded configuration the checks read.
        installed: The entry points supplying check sets. A hand-built set is the whole set.
        environment: The process environment, read by :meth:`enforce` and :meth:`enforces`.
        application: The application's own set, which always runs.
        scan: Reads what the root's scan of ``app.packages`` found; ``None`` in
            a root that scans none.
        prepared: By check set, what was read for that set's checks; :meth:`run`
            fills it before any check is called.
    """

    config: ConfigContext
    installed: InstalledEntryPoints
    environment: Environment
    application: CheckSet = DEPLOY_CHECKS
    scan: Scan | None = field(default=None, compare=False)
    prepared: Mapping[CheckSet, tuple[object, ...]] = field(default_factory=dict, compare=False)

    @property
    def discovered(self) -> AppComponents:
        """What the root's scan found.

        Raises:
            InvalidUse: When the run belongs to a root that scans no package.
            ConfigError: When a package cannot be scanned.
        """
        if self.scan is None:
            raise InvalidUse("this deploy-check run belongs to a root that scans no package")
        return self.scan()

    def prepared_for(self, checks: CheckSet) -> tuple[object, ...]:
        """What was read for *checks*; nothing when the set prepares nothing."""
        return self.prepared.get(checks, ())

    @cached_property
    def _written(self) -> ChecksConfig:
        """Decode the written section once per run."""
        return ChecksConfig.written(self.config)

    @cached_property
    def silenced(self) -> tuple[str, ...]:
        """The ids listed under ``checks.silenced``, validated once per run."""
        return self._written.silenced_ids()

    def unknown_paths(self, paths: Iterable[str]) -> tuple[str, ...]:
        """Return the *paths* no installed check set and no declared configuration key matches."""
        installed = self.installed.names(DEPLOY_CHECKS_GROUP)
        return tuple(
            path for path in paths if path not in installed and self.config.raw(path) is None
        )

    def enforces(self, check_id: str) -> bool:
        """Whether the environment is deployed and *check_id* is not silenced."""
        return self.environment.is_deployed and check_id not in self.silenced

    def run(self, scope: CheckScope = UNSCOPED) -> DeployReport:
        """Import application checks and run the checks of every path *scope* uses.

        Raises:
            ConfigError: When the checks section, its modules or silenced ids are
                invalid, a used set needs a missing third-party module, or a
                set's preparation is refused before any check is called.
            ModuleNotFoundError: When a used set misses a module of loom itself.
            InvalidValue: When two sets register one check id.
        """
        self._written.import_modules()
        silenced = self.silenced
        selection = _Selection.choose(self, scope)
        judged = replace(self, prepared=selection.prepared(self, scope))
        results = tuple(
            CheckResult(id=check_id, message=finding.message, hint=finding.hint)
            for check_id, check in selection.checks.items()
            if check_id not in silenced
            if (finding := check(judged)) is not None
        )
        return DeployReport(
            results=results,
            silenced=silenced,
            checked=selection.checked,
            skipped=selection.skipped,
        )

    def enforce(self, scope: CheckScope = UNSCOPED) -> DeployReport | None:
        """Run at startup when deployed, logging silences and warnings.

        The paths of :data:`CHECK_ONLY_PATHS` are left out, so their check sets
        are not imported.

        Returns:
            The report, or ``None`` when the environment runs no check.

        Raises:
            DeployCheckError: When a check of level error has a finding.
            ConfigError: When the checks cannot run, as in :meth:`run`.
        """
        if not self.environment.is_deployed:
            _logger.warning(
                ChecksEvent.DEPLOY_SKIPPED, extra={LogField.ENVIRONMENT: str(self.environment)}
            )
            return None
        report = self.run(replace(scope, excluded=scope.excluded | CHECK_ONLY_PATHS))
        if report.silenced:
            _logger.warning(
                ChecksEvent.DEPLOY_SILENCED,
                extra={
                    LogField.ENVIRONMENT: str(self.environment),
                    ChecksKey.IDS: list(report.silenced),
                },
            )
        for result in report.warnings:
            _logger.warning(
                ChecksEvent.DEPLOY_WARNED,
                extra={ChecksKey.ID: result.id, ChecksKey.MESSAGE: result.message},
            )
        if report.errors:
            raise DeployCheckError(self.environment, report.errors)
        return report


import loom.core.config.checks as _config_checks  # noqa: E402
import loom.core.config.secret_checks as _secret_checks  # noqa: E402

_ = (_config_checks, _secret_checks)


__all__ = [
    "CHECK_ID",
    "CHECK_ONLY_PATHS",
    "DEPLOY_CHECKS",
    "MODULES_KEY",
    "SILENCED_KEY",
    "CheckLevel",
    "CheckResult",
    "CheckRun",
    "ChecksConfig",
    "CheckScope",
    "CheckSet",
    "UNSCOPED",
    "DeployCheck",
    "DeployCheckError",
    "DeployReport",
    "Finding",
    "InstalledChecks",
    "Prepare",
    "RunCheck",
    "Scan",
    "SkipReason",
    "SkippedCheck",
    "deploy_check",
]
