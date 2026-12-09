"""A function running jobs: composed with Lambda pool defaults, each job run within the invocation.

Shared by the ``jobs`` function, the queued event triggers and the direct ones.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, NoReturn, cast

import msgspec

from loom.composition import LoopHost
from loom.connections.aws import AwsClients, aws_island
from loom.core.config import ConfigError
from loom.core.job.config import JobSettings
from loom.core.job.envelope import JobEnvelope
from loom.core.job.event import JobEvent, JobKey
from loom.core.job.outcome import JobOutcome
from loom.core.job.policy import Redelivery, RetryPolicy
from loom.core.job.run import EnvelopeInvocation
from loom.core.job.runner import JobRunner
from loom.core.job.settlement import JobSettlement
from loom.core.observability.event import Scope
from loom.jobs.aws.queue import AbandonedMessage, SQSRecord
from loom.jobs.aws.settlement import SQSJobSettlement
from loom.jobs.aws.sqs import SQSConfig
from loom.serverless.event import ServerlessEvent, ServerlessKey

if TYPE_CHECKING:
    from loom.composition import Application
    from loom.core.job.job import Job

_log = logging.getLogger(__name__)
TIMEOUT_SAFETY_MARGIN_MS = 1000
"""Stop starting jobs when fewer than one second remains in the invocation."""

Read = Callable[[Any], Sequence[tuple[JobEnvelope, str | None]]]
"""Reads a message body or an event into the jobs it runs, in order, each with its span id."""


class LambdaJobHost(LoopHost):
    """Serve job invocations and report decoding failures on the Lambda application's loop."""

    def start(self) -> None:
        """Open the application and log the selected job transport."""
        super().start()
        _log.info(
            ServerlessEvent.JOB_TRANSPORT_SELECTED,
            extra={
                ServerlessKey.TRANSPORT: type(self._application.jobs.default_transport).__qualname__
            },
        )

    def fail_in_span(self, error: Exception, name: str, **meta: Any) -> NoReturn:
        """Raise the failure of a message or event that could not run its job."""
        with self._application.observability.span(Scope.JOB, name, **meta):
            raise error


@dataclass(frozen=True)
class JobConsumer:
    """Run envelopes through one runner and the application's resolved job options."""

    settings: JobSettings
    runner: JobRunner

    @classmethod
    def for_direct_events(cls, application: Application) -> JobConsumer:
        """Run direct-event jobs under the application's job settings."""
        return cls(application.job_settings, cls._runner_for(application, Redelivery.SAME))

    @staticmethod
    def _runner_for(application: Application, redelivery: Redelivery) -> JobRunner:
        """The runner of *application*'s jobs on a transport that redelivers as *redelivery*."""
        kernel = application.kernel
        return JobRunner(
            EnvelopeInvocation(kernel.factory, kernel.executor, application.observability),
            redelivery=redelivery,
            execution_observer=kernel.execution_observer,
        )

    async def run_envelope(
        self,
        envelope: JobEnvelope,
        job_type: type[Job[Any]],
        task_id: str | None,
        context: Any,
        *,
        attempt: int,
        postponements: int,
    ) -> JobOutcome:
        """Run an envelope using this consumer's policy and invocation time limit."""
        options = self.settings.options_for(job_type)
        return await self.runner.run(
            options.delivery_for(
                job_type,
                msgspec.structs.replace(envelope, task_id=task_id),
                attempt=attempt,
                postponements=postponements,
                timeout_s=run_timeout(options.timeout, context),
            )
        )


@dataclass(frozen=True)
class QueueConsumer(JobConsumer):
    """A queue's runner, unknown-job policy and message settlement."""

    unknown_job_policy: RetryPolicy
    settlement: JobSettlement[SQSRecord]

    @classmethod
    def from_application(
        cls, application: Application, queue_name: str, jobs: Iterable[type[Job[Any]]]
    ) -> QueueConsumer:
        """Check the queue *queue_name* at Init, and fix the policies *jobs* run under.

        The queue's dead-letter policy is read here, with the application's own client
        and its retries: ``GetQueueAttributes`` and ``GetQueueUrl`` once per cold
        start. An invocation never reads queue metadata. The application's own
        settings are untouched; one line logs the consumer's policies. A FIFO
        queue brings a message back unchanged and without a delay (``Redelivery.SAME``);
        any other waits the delay it is sent with (``Redelivery.DELAYED``).

        Raises:
            ConfigError: When ``sqs.queues`` maps no URL for *queue_name*, a job on a
                ``dead_letter`` queue has ``max_attempts`` in its own ``jobs.<Job>.retry``,
                or the SDK fails to read the queue, naming it.
            SQSQueueConfigError: When a ``dead_letter`` queue has no readable ``RedrivePolicy``.
        """
        config = SQSConfig.load(application.config)
        if queue_name not in config.queues:
            raise ConfigError(f"sqs.queues.{queue_name} is missing: a function consumes that queue")
        clients = application.kernel.container.resolve(AwsClients)
        settlement = SQSJobSettlement(clients, config, queue_name)
        queue = settlement.queue
        if queue.abandoned is AbandonedMessage.DEAD_LETTER:
            try:
                queue.read_dead_letter(clients.client("sqs", config))
            except aws_island().sdk_errors() as exc:
                raise ConfigError(
                    f"cannot read queue {queue_name!r} of sqs.queues at Init: "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
        served = list(jobs)
        base = application.job_settings
        settings = base.with_retries(
            queue.retries_for(served, lambda job: base.options_for(job).retry)
        )
        redelivery = queue.redelivery
        if served:
            _log.info(
                JobEvent.RETRY_POLICIES_DESCRIBED,
                extra={
                    JobKey.QUEUE: queue_name,
                    JobKey.RETRY_POLICIES: settings.describe_retries(redelivery, served),
                },
            )
        return cls(
            settings,
            cls._runner_for(application, redelivery),
            queue.unknown_job_policy(),
            settlement,
        )


def remaining_ms(context: Any) -> int | None:
    """The milliseconds left in the invocation; ``None`` without a Lambda context."""
    remaining = getattr(context, "get_remaining_time_in_millis", None)
    return cast(Callable[[], int], remaining)() if callable(remaining) else None


def run_timeout(job_timeout: int | None, context: Any) -> float | None:
    """The time a job may take: its own timeout, or what remains of the invocation."""
    limits: list[float] = []
    remaining = remaining_ms(context)
    if remaining is not None:
        limits.append(max(0.0, (remaining - TIMEOUT_SAFETY_MARGIN_MS) / 1000))
    if job_timeout is not None:
        limits.append(float(job_timeout))
    return min(limits) if limits else None
