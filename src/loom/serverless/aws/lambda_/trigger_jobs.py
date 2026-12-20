"""The jobs a trigger runs, for a function at startup and for a deployment ahead of it."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from loom.core.config import ConfigContext, ConfigError
from loom.core.engine.signature import ExecuteSignature
from loom.core.job.config import JobSettings
from loom.core.job.job import Job
from loom.core.use_case.markers import marks_input
from loom.rest.selection import UncomposableDeclaration
from loom.serverless.aws.lambda_.functions import (
    EventTrigger,
    HttpTrigger,
    JobsTrigger,
    LambdaConfig,
    Trigger,
)


@dataclass(frozen=True, slots=True)
class TriggerJobs:
    """A set of jobs by qualified name: every discovered one, or those one function runs."""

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

    def run_by(self, ctx: ConfigContext, name: str, trigger: Trigger) -> TriggerJobs:
        """The jobs function *name* runs; none for an HTTP function.

        Raises:
            ConfigError: When an event trigger names a job that cannot run for
                it, or a job's input queue is written as a placeholder.
        """
        if isinstance(trigger, HttpTrigger):
            return TriggerJobs({})
        if isinstance(trigger, EventTrigger):
            return TriggerJobs.from_jobs((self.job_of(name, trigger),))
        return self._reading_from(ctx, trigger)

    @property
    def names(self) -> tuple[str, ...]:
        """The qualified names of the jobs, sorted."""
        return tuple(sorted(self.by_name))

    @property
    def output_queues(self) -> tuple[str, ...]:
        """The queues the jobs declare they send to, sorted."""
        queues = {queue for job in self.by_name.values() for queue in job.__output_queues__}
        return tuple(sorted(queues))

    def _reading_from(self, ctx: ConfigContext, trigger: JobsTrigger) -> TriggerJobs:
        assert trigger.queue is not None
        queues = JobSettings.written_input_queues(ctx, self.by_name.values())
        return TriggerJobs.from_jobs(
            job for job, queue in queues.items() if queue == trigger.queue.name
        )


@dataclass(frozen=True, slots=True)
class FunctionJobs:
    """Which discovered jobs each function of a deployment runs.

    Attributes:
        by_function: The jobs of each function, by its name; none for an HTTP function.
        without_function: The jobs no function runs: another deployment has to
            read their queue.
    """

    by_function: Mapping[str, TriggerJobs]
    without_function: TriggerJobs

    @classmethod
    def resolve(
        cls,
        ctx: ConfigContext,
        declared: LambdaConfig,
        jobs: Iterable[type[Job[Any]]],
        queues: Collection[str],
    ) -> FunctionJobs:
        """Give each function its jobs, stopping at the first refusal.

        Args:
            ctx: The configuration as written.
            declared: The functions, resolved in declaration order.
            jobs: The discovered jobs.
            queues: The keys of ``sqs.queues``.

        Raises:
            ConfigError: An event trigger names a job that cannot run for it,
                a job's input queue is written as a placeholder, or a job
                sends to a queue outside *queues*.
            UncomposableDeclaration: A job does not compile.
        """
        discovered = TriggerJobs.from_jobs(jobs)
        by_function: dict[str, TriggerJobs] = {}
        for name, function in declared.functions.items():
            with UncomposableDeclaration.at(f"lambda.functions.{name}"):
                by_function[name] = discovered.run_by(ctx, name, function.trigger)
                for job in by_function[name].by_name.values():
                    cls._check_output_queues(name, job, queues)
        run = {job for found in by_function.values() for job in found.by_name}
        return cls(
            by_function,
            TriggerJobs.from_jobs(
                job for name, job in discovered.by_name.items() if name not in run
            ),
        )

    @staticmethod
    def _check_output_queues(name: str, job: type[Job[Any]], queues: Collection[str]) -> None:
        unknown = sorted(set(job.__output_queues__) - set(queues))
        if unknown:
            raise ConfigError(
                f"lambda.functions.{name} runs {job.__qualname__}, whose __output_queues__ "
                f"names {', '.join(unknown)}: each must be a key of sqs.queues "
                f"(declared: {', '.join(sorted(queues)) or 'none'})"
            )
