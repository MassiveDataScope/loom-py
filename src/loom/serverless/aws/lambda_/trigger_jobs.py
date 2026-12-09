"""The job an event trigger runs, refused at startup and by ``loom check --deploy`` alike."""

from __future__ import annotations

import contextlib
from collections.abc import Generator, Mapping
from typing import TYPE_CHECKING, Any

from loom.core.config import ConfigError
from loom.core.engine.errors import CompilationError
from loom.core.engine.signature import ExecuteSignature
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.use_case.markers import marks_input
from loom.serverless.aws.lambda_.functions import EventTrigger, JobsTrigger, declared_lambda

if TYPE_CHECKING:
    from loom.composition.checked import CheckedProject
    from loom.composition.project import Project
    from loom.core.job.job import Job


class UncomposableDeclaration(ConfigError):
    """A declaration start-up would refuse to compose, reported against where it is written."""

    @classmethod
    @contextlib.contextmanager
    def at(cls, where: str) -> Generator[None]:
        """Report what start-up would refuse inside the block as this error, naming *where*.

        Raises:
            UncomposableDeclaration: A use case, job or REST declaration does
                not compose; the fault is chained as the cause.
        """
        from loom.rest.selection import InterfaceCompilationError

        try:
            yield
        except (CompilationError, InterfaceCompilationError, InvalidUse, InvalidValue) as exc:
            raise cls(f"{where} cannot be composed: {exc}") from exc


def trigger_job(
    name: str, trigger: EventTrigger, jobs: Mapping[str, type[Job[Any]]]
) -> type[Job[Any]]:
    """The job of *jobs*, by qualified name, the event trigger of function *name* runs.

    Raises:
        ConfigError: When no job of *jobs* is called so, or its ``execute``
            declares no ``Input()`` command or requires another parameter,
            which an event cannot give.
        CompilationError: An annotation of its ``execute`` cannot be resolved.
    """
    where = f"lambda.functions.{name}.trigger.job"
    job_type = jobs.get(trigger.job)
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


def check_triggers(project: Project | CheckedProject) -> None:
    """Refuse, as startup would, a misdeclared ``lambda`` section or an event trigger's job.

    Args:
        project: The loaded project, or the configuration ``loom check`` loaded as written.

    Raises:
        ConfigError: When ``lambda.functions`` is misdeclared, the jobs
            cannot be discovered, or :func:`trigger_job` refuses one; an
            :class:`UncomposableDeclaration` when a job does not compile.
    """
    functions = declared_lambda(project.config).functions
    events = {
        name: function.trigger
        for name, function in functions.items()
        if isinstance(function.trigger, EventTrigger)
    }
    consumes_jobs = any(isinstance(f.trigger, JobsTrigger) for f in functions.values())
    if not events and not consumes_jobs:
        return
    jobs = {job.__qualname__: job for job in project.discovered.jobs}
    for name, trigger in events.items():
        with UncomposableDeclaration.at(f"lambda.functions.{name}"):
            trigger_job(name, trigger, jobs)
