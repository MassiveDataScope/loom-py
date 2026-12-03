"""Common contracts for component discovery engines."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, fields
from typing import Any, Final

from loom.core.di.installer import Installer
from loom.core.job.callback import JobCallback
from loom.core.job.job import Job
from loom.core.model import BaseModel
from loom.core.use_case.use_case import UseCase

_KINDS: Final[tuple[tuple[str, type[Any]], ...]] = (
    ("use_cases", UseCase),
    ("jobs", Job),
    ("installers", Installer),
    ("callbacks", JobCallback),
)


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
        classes: Every concrete class the scanned modules define, once per name
            that binds it.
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
        installer, callback. A model declares its own ``__tablename__``.

        Args:
            classes: Concrete classes to group; a repeated one is grouped once.
            agent_specs: Agent artifact paths or globs.

        Returns:
            The components, with *classes* unchanged in ``classes``.
        """
        found = tuple(classes)
        groups: dict[str, list[type[Any]]] = {}
        for candidate in dict.fromkeys(found):
            kind = cls._kind_of(candidate)
            if kind is not None:
                groups.setdefault(kind, []).append(candidate)
        return cls(
            models=tuple(groups.get("models", ())),
            use_cases=tuple(groups.get("use_cases", ())),
            jobs=tuple(groups.get("jobs", ())),
            installers=tuple(groups.get("installers", ())),
            callbacks=tuple(groups.get("callbacks", ())),
            classes=found,
            agent_specs=tuple(agent_specs),
        )

    @staticmethod
    def _kind_of(candidate: type[Any]) -> str | None:
        if issubclass(candidate, BaseModel) and "__tablename__" in vars(candidate):
            return "models"
        return next((kind for kind, base in _KINDS if issubclass(candidate, base)), None)

    def with_changes(self, **changes: Any) -> AppComponents:
        """Return a copy with some fields replaced.

        Args:
            **changes: New value of each field to replace, by field name.

        Returns:
            The copy; every field not named keeps its value.
        """
        current = {field.name: getattr(self, field.name) for field in fields(self)}
        return AppComponents(**(current | changes))
