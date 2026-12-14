"""The job an event trigger runs, refused at startup and by ``loom check --deploy`` alike."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from loom.core.config import ConfigError
from loom.core.engine.signature import ExecuteSignature
from loom.core.job.job import Job
from loom.core.use_case.markers import marks_input
from loom.rest.selection import UncomposableDeclaration
from loom.serverless.aws.lambda_.functions import EventTrigger, LambdaConfig


@dataclass(frozen=True, slots=True)
class TriggerJobs:
    """The jobs a function's trigger may run, by qualified name."""

    by_name: Mapping[str, type[Job[Any]]]

    @classmethod
    def from_jobs(cls, jobs: Iterable[type[Job[Any]]]) -> TriggerJobs:
        """Key discovered or consumed jobs by qualified name."""
        return cls({job.__qualname__: job for job in jobs})

    def job_of(self, name: str, trigger: EventTrigger) -> type[Job[Any]]:
        """Return the job the event trigger of function *name* runs.

        Raises:
            ConfigError: When the named job is absent, or its ``execute``
                declares no ``Input()`` command or requires another parameter,
                which an event cannot give.
            CompilationError: An annotation of its ``execute`` cannot be resolved.
        """
        where = f"lambda.functions.{name}.trigger.job"
        job_type = self.by_name.get(trigger.job)
        if job_type is None:
            raise ConfigError(f"{where} names {trigger.job!r}, which is no discovered Job")
        parameters = ExecuteSignature(job_type).parameters
        if not any(marks_input(parameter.default) for parameter in parameters):
            raise ConfigError(f"{where}: {trigger.job}.execute declares no Input() command")
        required = [parameter.name for parameter in parameters if parameter.is_required]
        if required:
            raise ConfigError(
                f"{where}: {trigger.job}.execute requires {', '.join(required)}, "
                "which an event cannot give"
            )
        return job_type

    def check(self, declared: LambdaConfig) -> None:
        """Check each event trigger in declaration order, stopping at the first refusal.

        Raises:
            ConfigError: An event trigger names a job that cannot run for it.
            UncomposableDeclaration: A job does not compile.
        """
        for name, function in declared.functions.items():
            if not isinstance(function.trigger, EventTrigger):
                continue
            with UncomposableDeclaration.at(f"lambda.functions.{name}"):
                self.job_of(name, function.trigger)
