"""Common contracts for component discovery engines."""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, fields
from typing import Any, Final

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.installer import Installer
from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.errors import CompilationError
from loom.core.job.callback import JobCallback
from loom.core.job.job import Job
from loom.core.log_names import LogEvent
from loom.core.model import BaseModel
from loom.core.model.introspection import ModelDeclaration
from loom.core.use_case.use_case import UseCase

_KINDS: Final[tuple[type[Any], ...]] = (UseCase, Job, Installer, JobCallback)

_logger = logging.getLogger(__name__)


class DiscoveryEvent(LogEvent):
    """What component discovery logs."""

    NO_JOBS_DISCOVERED = "loom.discovery.no_jobs_discovered"


class DuplicateJobName(ConfigError):
    """Two jobs have the same qualified name."""


class UndiscoveredJob(ConfigError):
    """An entry point names a job that ``app.packages`` does not discover."""


@dataclass(frozen=True)
class AppComponents:
    """The components an application is composed from.

    Attributes:
        models: Discovered persistent models.
        use_cases: Discovered use cases.
        agent_specs: Agent artifact paths or globs declared in ``app.agents``.
        jobs: Discovered jobs.
        installers: Discovered installers.
        callbacks: Discovered job callbacks.
        classes: Every concrete class the components were grouped from.
    """

    models: tuple[type[BaseModel], ...]
    use_cases: tuple[type[UseCase[object, object]], ...]
    agent_specs: tuple[str, ...] = ()
    jobs: tuple[type[Job[Any]], ...] = ()
    installers: tuple[type[Installer], ...] = ()
    callbacks: tuple[type[JobCallback], ...] = ()
    classes: tuple[type[Any], ...] = ()

    @classmethod
    def from_classes(
        cls, classes: Iterable[type[Any]], *, agent_specs: Sequence[str] = ()
    ) -> AppComponents:
        """Group concrete classes by component kind, keeping their order.

        A class belongs to the first kind it matches: model, use case, job,
        installer, callback. A model declares its own string ``__tablename__``.

        Args:
            classes: Concrete classes to group; a repeated one is grouped once.
            agent_specs: Agent artifact paths or globs.

        Returns:
            The components, with *classes* unchanged in ``classes``.

        Raises:
            DuplicateJobName: Two jobs share a qualified name, which names the
                task every composition dispatches and consumes.
        """
        found = tuple(classes)
        groups: defaultdict[type[Any], dict[type[Any], None]] = defaultdict(dict)
        for candidate in found:
            kind = cls._kind_of(candidate)
            if kind is not None:
                groups[kind].setdefault(candidate)
        names: set[str] = set()
        for job in groups[Job]:
            if job.__qualname__ in names:
                raise DuplicateJobName(f"Duplicate job qualname {job.__qualname__!r}")
            names.add(job.__qualname__)
        return cls(
            models=tuple(groups[BaseModel]),
            use_cases=tuple(groups[UseCase]),
            jobs=tuple(groups[Job]),
            installers=tuple(groups[Installer]),
            callbacks=tuple(groups[JobCallback]),
            classes=found,
            agent_specs=tuple(agent_specs),
        )

    @staticmethod
    def _kind_of(candidate: type[Any]) -> type[Any] | None:
        if ModelDeclaration(candidate).persistible_model is not None:
            return BaseModel
        return next((kind for kind in _KINDS if issubclass(candidate, kind)), None)

    @property
    def compilables(self) -> tuple[type[Compilable], ...]:
        """Every use case and every job, the set every composition compiles."""
        return (*self.use_cases, *self.jobs)

    def check_compilables(self) -> None:
        """Compile every use case and job, as start-up does.

        Raises:
            ConfigError: When one does not compile.
        """
        compiler = UseCaseCompiler()
        for component in self.compilables:
            try:
                compiler.compile(component)
            except CompilationError as exc:
                raise ConfigError(str(exc)) from exc

    def build_installers(self, config: ConfigContext) -> tuple[Installer, ...]:
        """Build each installer class from *config*, in order, resolving its placeholders.

        Raises:
            ConfigError: When an installer's configuration section is missing or invalid.
        """
        return tuple(installer.from_config(config) for installer in self.installers)

    def check_installers(self, config: ConfigContext) -> None:
        """Validate what each installer reads from *config* as written, resolving no placeholder.

        Raises:
            ConfigError: When an installer's configuration section is invalid as written.
        """
        for installer in self.installers:
            installer.check_config(config)

    def consumed_jobs(self, explicit: Sequence[type[Job[Any]]]) -> tuple[type[Job[Any]], ...]:
        """The jobs an entry point consumes: *explicit* ones, or every job when empty.

        Every job stays executable either way; *explicit* only selects.

        Raises:
            UndiscoveredJob: An explicit job is not among the discovered jobs.
        """
        undiscovered = [job.__qualname__ for job in explicit if job not in self.jobs]
        if undiscovered:
            raise UndiscoveredJob(
                f"jobs= names {', '.join(undiscovered)}, which app.packages does not "
                "discover. Every composition executes the same jobs: add its package "
                "to app.packages."
            )
        consumed = tuple(explicit) or self.jobs
        if not consumed:
            _logger.warning(DiscoveryEvent.NO_JOBS_DISCOVERED)
        return consumed

    def with_additional_use_cases(
        self, use_cases: Iterable[type[UseCase[Any, Any, Any]]]
    ) -> AppComponents:
        """Return these components plus the use cases they lack, first seen first."""
        known = set(self.use_cases)
        new_use_cases = tuple(
            use_case for use_case in dict.fromkeys(use_cases) if use_case not in known
        )
        return self.with_changes(use_cases=(*self.use_cases, *new_use_cases))

    def with_new_use_cases_and_models(
        self, use_cases: Iterable[type[UseCase[Any, Any, Any]]]
    ) -> AppComponents:
        """Add missing use cases and each new use case's persistible main model."""
        extended = self.with_additional_use_cases(use_cases)
        added_models: dict[type[BaseModel], None] = {}
        known_models = set(self.models)
        for use_case in extended.use_cases[len(self.use_cases) :]:
            model = use_case.main_repo_model()
            persistible = ModelDeclaration(model).persistible_model if model is not None else None
            if persistible is not None and persistible not in known_models:
                added_models.setdefault(persistible)
        return extended.with_changes(models=(*self.models, *added_models))

    def with_changes(self, **changes: Any) -> AppComponents:
        """Return a copy with some fields replaced.

        Args:
            **changes: New value of each field to replace, by field name.

        Returns:
            The copy; every field not named keeps its value.
        """
        current = {field.name: getattr(self, field.name) for field in fields(self)}
        return AppComponents(**(current | changes))
