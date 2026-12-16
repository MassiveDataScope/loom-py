"""The Lambda entry point: serve the trigger the deployed function declares.

An event trigger's job and identity come from the configuration only. A
direct trigger fails the invocation at the first job that fails, so Lambda
retries the event, then sends it to the on-failure destination; via SQS each
message is settled by what its job came to: a final failure is dead-lettered.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Protocol

from loom.composition import CompositionErrorCode, CompositionStateError, Recipe
from loom.core.checks import CheckScope
from loom.core.config import ConfigError, ConfigSection
from loom.core.errors import MalformedJobMessage
from loom.core.identity import ON_BEHALF_OF_ATTRIBUTE, Identity
from loom.core.identity.wire import Delegation
from loom.core.job.envelope import JobEnvelope
from loom.core.job.outcome import Abandoned, Failed, failure_log_fields
from loom.core.log_names import LogField
from loom.core.logger import LogRuntime
from loom.core.stores import LAMBDA_PROFILE
from loom.serverless.aws.lambda_._jobs import (
    JobConsumer,
    LambdaJobHost,
    QueueConsumer,
    Read,
)
from loom.serverless.aws.lambda_._refusals import (
    COMPONENT,
    LambdaUnservedConfigError,
    _refuse_stdio,
    _written_transports,
)
from loom.serverless.aws.lambda_.functions import (
    EventTrigger,
    HttpTrigger,
    JobsTrigger,
    LambdaConfig,
    source_of,
)
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs
from loom.serverless.aws.lambda_.triggers import (
    Decoded,
    Decoder,
    eventbridge,
    parsed,
    s3,
    schedule,
    sns,
)
from loom.serverless.aws.lambda_.triggers.sqs import QueueSource, SQSBatch
from loom.serverless.event import ServerlessEvent, ServerlessKey

if TYPE_CHECKING:
    from loom.ai.config import AiConfig
    from loom.composition import Application, Project
    from loom.core.engine.execution_observer import ExecutionObserver
    from loom.core.job.job import Job

_log = logging.getLogger(__name__)
_refusal_log = logging.getLogger("loom.serverless.aws.lambda_._refusals")
_DIRECT: Final[Mapping[str, Decoder]] = {
    "eventbridge": eventbridge.decode,
    "s3": s3.decode,
    "sns": sns.decode,
    "schedule": schedule.decode,
}
_VIA_SQS: Final[Mapping[str, Decoder]] = {**_DIRECT, "sns": sns.decode_message}


class LambdaHandler(Protocol):
    """The Lambda function handler :meth:`LambdaRuntime.mount` returns, owning its application."""

    def __call__(self, event: dict[str, Any], context: Any) -> Any:
        """Answer one invocation."""
        ...

    def close(self) -> None:
        """Close the application and its loop, from a shutdown hook or a test; idempotent."""
        ...


_Bind = Callable[["Application"], LambdaHandler]


class LambdaRuntime:
    """Serve a composed application from AWS Lambda, as the deployed function's trigger asks.

    Swapping ``FastAPIRuntime()`` for ``LambdaRuntime()`` in ``create_app``
    serves the same routes, authentication and error bodies to API Gateway
    HTTP API (payload 2.0); without a declared function, every interface.

    Unlike other adapters, :meth:`mount` opens the application: Lambda calls
    ``create_app`` at Init, and the handler returned keeps it open across warm
    invocations. A failure to open propagates, so Init fails.

    One instance composes one application.

    Args:
        function: The function of ``lambda.functions`` to serve; the one
            ``app.entry`` names when omitted. Pin it in code for a function
            whose trigger declares an identity.
        jobs: The discovered jobs a function running jobs consumes; every
            discovered job when empty.
        execution_observer: Receives the executor events of a function running jobs.
    """

    def __init__(
        self,
        *,
        function: str | None = None,
        jobs: Sequence[type[Job[Any]]] = (),
        execution_observer: ExecutionObserver | None = None,
    ) -> None:
        self._function = function
        self._jobs = tuple(jobs)
        self._execution_observer = execution_observer
        self._bind: _Bind | None = None
        self._handler: LambdaHandler | None = None

    def recipe(self, project: Project) -> Recipe:
        """Compose what the function's trigger serves, with the Lambda pool profile.

        Raises:
            LambdaUnservedConfigError: When the configuration or the manifest
                declares what a Lambda function does not serve.
            CompositionStateError: When this instance already composed an
                application.
            ConfigError: When ``lambda.functions`` is misdeclared, an argument
                does not apply to the trigger, or its job or REST composition
                is refused.
        """
        if self._bind is not None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_ALREADY_COMPOSED.issue(component=COMPONENT)
            )
        self._refuse_unserved_config(project)
        name, trigger = LambdaConfig.declared_in(project.config).served_trigger(
            self._function, project.app.entry
        )
        if trigger is None or isinstance(trigger, HttpTrigger):
            recipe, self._bind = self._compose_http(project, name)
        else:
            assert name is not None
            recipe, self._bind = self._compose_jobs(project, name, trigger)
        return recipe

    def mount(self, application: Application) -> LambdaHandler:
        """Open *application* once, at Init, and return the warm invocation handler.

        Raises:
            CompositionStateError: When :meth:`recipe` has not run on this
                instance, or it is already bound.
            LambdaUnservedConfigError: When an MCP server resolves to ``transport: stdio``.
            Exception: The failure to open the application, as itself.
        """
        if self._bind is None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_RECIPE_MISSING.issue(component=COMPONENT)
            )
        if self._handler is not None:
            raise CompositionStateError(
                CompositionErrorCode.RUNTIME_ALREADY_COMPOSED.issue(component=COMPONENT)
            )
        self._check_resolved_ai(application.ai.config)
        self._handler = self._bind(application)
        return self._handler

    def close(self) -> None:
        """Close the bound handler, as :meth:`LambdaHandler.close` does."""
        if self._handler is not None:
            self._handler.close()

    @staticmethod
    def _refuse_unserved_config(project: Project) -> None:
        """Refuse, from the configuration alone, what no Lambda function serves.

        Runs before discovery: a metrics scrape and an MCP server spoken to over
        stdio. The ``ai`` section is read as written, so a transport given by an
        interpolation is not seen here: :meth:`_check_resolved_ai` refuses it at Init.

        Args:
            project: What the entry point composes from.

        Raises:
            LambdaUnservedConfigError: When metrics are enabled or an MCP server
                declares ``transport: stdio``.
        """
        if project.observability_config.prometheus.enabled:
            raise LambdaUnservedConfigError(
                "observability.prometheus.enabled",
                "a Lambda function serves no metrics scrape. Disable it for this entry point.",
            )
        _refuse_stdio(_written_transports(project.config.raw(f"{ConfigSection.AI}.mcp_servers")))

    @staticmethod
    def _check_resolved_ai(config: AiConfig | None) -> None:
        """Refuse and warn, once at Init, on the ``ai`` section as resolved.

        Catches a stdio transport given by an interpolation, which
        :meth:`_refuse_unserved_config` cannot see, and logs one warning per agent
        endpoint key, ignored because a Lambda function serves no agent endpoint.

        Args:
            config: The decoded ``ai`` section, or ``None`` when it is absent.

        Raises:
            LambdaUnservedConfigError: When an MCP server resolves to ``transport: stdio``.
        """
        if config is None:
            return
        _refuse_stdio({name: server.transport for name, server in config.mcp_servers.items()})
        for key in config._endpoint_keys():
            _refusal_log.warning(
                ServerlessEvent.AGENT_ENDPOINT_IGNORED, extra={ServerlessKey.CONFIG_KEY: key}
            )

    def _compose_http(self, project: Project, name: str | None) -> tuple[Recipe, _Bind]:
        if self._jobs or self._execution_observer is not None:
            raise ConfigError(f"{COMPONENT} jobs= and execution_observer= run jobs, not http")
        from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler

        return LambdaHTTPHandler.compose(project, name)

    def _compose_jobs(
        self, project: Project, name: str, trigger: JobsTrigger | EventTrigger
    ) -> tuple[Recipe, _Bind]:
        from loom.rest.discovery import RestRoutes

        components = RestRoutes(project).components
        consumed = components.consumed_jobs(self._jobs)
        recipe = Recipe(
            profile=LAMBDA_PROFILE,
            discovered=components,
            check_scope=CheckScope.without_rest(),
            agents=True,
            agent_endpoints=False,
            log_runtime=LogRuntime.LAMBDA,
            execution_observer=self._execution_observer,
            connection_only=not components.models,
        )
        jobs = TriggerJobs.from_jobs(consumed)
        if not isinstance(trigger, EventTrigger):
            assert trigger.queue is not None
            return recipe, functools.partial(self._bind_jobs, jobs.by_name, trigger.queue.name)
        job_type = jobs.job_of(name, trigger)
        if trigger.is_queued:
            return recipe, functools.partial(self._bind_queued_events, name, trigger, job_type)
        return recipe, functools.partial(self._bind_direct_events, name, trigger, job_type)

    @staticmethod
    def _bind_jobs(
        declared: Mapping[str, type[Job[Any]]],
        queue_name: str,
        application: Application,
    ) -> LambdaHandler:
        """The SQS batch handler of a ``jobs`` function: a final failure is abandoned."""
        served = [
            job
            for job in declared.values()
            if application.job_settings.options_for(job).queue == queue_name
        ]
        consumer = QueueConsumer.from_application(application, queue_name, served)
        host = LambdaJobHost(application)
        host.start()
        return SQSBatch(declared, host, consumer)

    @staticmethod
    def _bind_queued_events(
        name: str,
        trigger: EventTrigger,
        job_type: type[Job[Any]],
        application: Application,
    ) -> LambdaHandler:
        """The SQS batch handler of a queued event trigger: a final failure is abandoned."""
        assert trigger.queue is not None
        consumer = QueueConsumer.from_application(application, trigger.queue.name, [job_type])
        reader = _EventReader(name, trigger)
        source = QueueSource(
            read=lambda body: reader(parsed(body, "the SQS message body")),
            label=trigger.job,
            job=job_type,
        )
        host = LambdaJobHost(application)
        host.start()
        return SQSBatch({}, host, consumer, source)

    @staticmethod
    def _bind_direct_events(
        name: str, trigger: EventTrigger, job_type: type[Job[Any]], application: Application
    ) -> LambdaHandler:
        """The handler of a direct trigger: any failure fails the event, retried, then sent on."""
        read = _EventReader(name, trigger)
        host = LambdaJobHost(application)
        host.start()
        consumer = JobConsumer.for_direct_events(application)
        return _DirectEvents(consumer, host, job_type, read, trigger.job, name)


class _EventReader:
    """Decode a function's events into job envelopes using its declared identity."""

    def __init__(self, name: str, trigger: EventTrigger) -> None:
        self._name = name
        self._trigger = trigger
        self._source = source_of(trigger)
        decoders = _VIA_SQS if trigger.is_queued else _DIRECT
        self._decode = decoders[self._source]
        self._system = self._identity(None)

    def __call__(self, document: Any) -> tuple[tuple[JobEnvelope, str | None], ...]:
        """Decode one delivery in the source's record order."""
        return tuple(
            (
                JobEnvelope(
                    job=self._trigger.job,
                    payload=item.payload,
                    identity=self._identity_for(item),
                ),
                item.event_id,
            )
            for item in self._decode(document)
        )

    def _identity_for(self, item: Decoded) -> dict[str, Any] | None:
        """Use an AWS-recorded requester only for direct delivery."""
        if self._trigger.is_queued or item.requester is None:
            return self._system
        return self._identity(item.requester)

    def _identity(self, requester: str | None) -> dict[str, Any] | None:
        """The declared system identity of the trigger, encoded for its envelopes.

        It acts on behalf of *requester*, the caller AWS recorded for the event,
        when there is one: the only writer of ``loom:on_behalf_of``.
        """
        declared = self._trigger.identity
        attributes = dict(declared.attributes)
        if requester is not None:
            attributes[ON_BEHALF_OF_ATTRIBUTE] = requester
        identity = Identity(
            subject=declared.subject,
            roles=declared.roles,
            attributes=attributes,
            mechanism=f"lambda:{self._name}:{self._source}",
        )
        return Delegation(identity, None).encoded()


class _DirectEvents:
    """The warm invocation handler of a direct trigger: fails the event at its first failed job.

    Redelivery is ``Redelivery.SAME``: a ``JobPostponement`` is abandoned as one that cannot
    wait, and any other failure fails the invocation. Every run is attempt 1, so
    ``JOB_FAILED`` and ``JOB_ABANDONED`` are reported per invocation.
    """

    def __init__(
        self,
        consumer: JobConsumer,
        host: LambdaJobHost,
        job_type: type[Job[Any]],
        read: Read,
        label: str,
        function: str,
    ) -> None:
        self._consumer = consumer
        self._host = host
        self._job_type = job_type
        self._read = read
        self._label = label
        self._function = function

    def __call__(self, event: dict[str, Any], context: Any) -> None:
        """Run the jobs of *event* in order; any failure fails the invocation.

        Raises:
            Exception: The first job's failure, or the event's malformation,
                as itself: Lambda retries the event, then sends it to the
                on-failure destination.
        """
        try:
            for envelope, span_id in self._envelopes(event):
                outcome = self._host.run(
                    self._consumer.run_envelope(
                        envelope,
                        self._job_type,
                        span_id,
                        context,
                        attempt=1,
                        postponements=0,
                    )
                )
                if isinstance(outcome, Failed | Abandoned):
                    raise outcome.as_exception()
        except Exception as exc:
            _log.exception(
                ServerlessEvent.EVENT_JOB_FAILED,
                extra={LogField.JOB: self._label, **failure_log_fields(exc)},
            )
            raise

    def close(self) -> None:
        """Close the application and its loop; a second call does nothing."""
        self._host.close()

    def _envelopes(self, event: Any) -> Sequence[tuple[JobEnvelope, str | None]]:
        try:
            return self._read(event)
        except MalformedJobMessage as exc:
            self._host.fail_in_span(exc, self._label)
