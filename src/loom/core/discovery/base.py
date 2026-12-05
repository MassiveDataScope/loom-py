"""Common contracts for component discovery engines."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, fields
from typing import Any, Final

from loom.core.di.installer import Installer
from loom.core.job.callback import JobCallback
from loom.core.job.job import Job
from loom.core.model import BaseModel
from loom.core.model.introspection import ModelDeclaration
from loom.core.use_case.use_case import UseCase

_KINDS: Final[tuple[type[Any], ...]] = (UseCase, Job, Installer, JobCallback)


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
        """
        found = tuple(classes)
        groups: defaultdict[type[Any], dict[type[Any], None]] = defaultdict(dict)
        for candidate in found:
            kind = cls._kind_of(candidate)
            if kind is not None:
                groups[kind].setdefault(candidate)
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

    def with_changes(self, **changes: Any) -> AppComponents:
        """Return a copy with some fields replaced.

        Args:
            **changes: New value of each field to replace, by field name.

        Returns:
            The copy; every field not named keeps its value.
        """
        current = {field.name: getattr(self, field.name) for field in fields(self)}
        return AppComponents(**(current | changes))
