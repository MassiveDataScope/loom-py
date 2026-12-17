"""Job service wiring for the composition root."""

from __future__ import annotations

import asyncio
import importlib.util
import logging
import warnings
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, cast

from loom.composition.errors import JobTransportError
from loom.composition.event import CompositionEvent
from loom.connections.aws import AwsClients
from loom.core.bootstrap import Kernel
from loom.core.config import ConfigContext, ConfigSection
from loom.core.di.scope import Scope
from loom.core.job.callback import DispatchableCallbacks, JobCallback
from loom.core.job.config import JobSettings
from loom.core.job.event import JobEvent, JobKey
from loom.core.job.job import Job
from loom.core.job.service import JobService
from loom.core.job.timer import JobTimer
from loom.core.job.transport import JobTransport
from loom.core.observability.observability import Observability
from loom.core.plugins.optional import MissingExtraError
from loom.core.resources import Resource, ResourceKind, closing
from loom.core.symbols import import_symbol
from loom.jobs.inline import AsyncioJobTimer, InlineJobTransport

if TYPE_CHECKING:
    from loom.celery.config import CeleryConfig
    from loom.core.engine.execution_observer import ExecutionObserver
    from loom.core.engine.executor import UseCaseExecutor
    from loom.core.use_case.factory import UseCaseFactory

_log = logging.getLogger(__name__)


@dataclass(frozen=True, kw_only=True)
class JobTransportContext:
    """What a job transport is built with; a ``module:Class`` transport receives it.

    ``timer`` is the :class:`~loom.core.job.timer.JobTimer` a test bound in the
    container; ``can_wait_in_process`` says whether the entry point may hold
    delayed jobs in memory (not a Lambda). ``jobs`` are the discovered jobs this
    transport serves: those on ``celery.queues`` go to Celery instead. ``callbacks``
    holds the discovered job callbacks a dispatch may name. ``settings`` hold each job's
    queue, retries, countdown, timeout and priority in this application. ``aws``
    holds the application's AWS clients, closed with it.
    """

    config: ConfigContext
    aws: AwsClients
    factory: UseCaseFactory
    executor: UseCaseExecutor
    execution_observer: ExecutionObserver | None
    observability: Observability | None
    jobs: tuple[type[Job[Any]], ...] = ()
    callbacks: DispatchableCallbacks = field(default_factory=DispatchableCallbacks.any)
    settings: JobSettings = field(default_factory=JobSettings)
    timer: JobTimer | None = None
    can_wait_in_process: bool = True


_Built = tuple[JobTransport, tuple[Resource, ...]]


@dataclass(frozen=True, slots=True)
class JobTransports:
    """Builds the transports one application's job service sends through."""

    context: JobTransportContext

    def build(
        self, name: str | None
    ) -> tuple[JobTransport, Mapping[str, JobTransport], tuple[Resource, ...]]:
        """Build the default transport, routes by queue, and resources to close."""
        if name is None:
            transport, resources = self._implicit()
            return transport, {}, resources
        return self._routed(name)

    def _celery_config(self) -> CeleryConfig:
        try:
            from loom.celery.config import CeleryConfig
        except ImportError as exc:
            raise JobTransportError(
                "jobs are routed to celery, but the loom[celery] extra is not installed"
            ) from exc
        return self.context.config.section(ConfigSection.CELERY, CeleryConfig)

    def _celery_over(self, celery_cfg: CeleryConfig) -> _Built:
        from loom.celery.service import CeleryJobTransport

        try:
            app = celery_cfg.create_app()
        except ValueError as exc:
            raise JobTransportError(f"the celery section is invalid: {exc}") from exc
        service = CeleryJobTransport(
            app,
            execution_observer=self.context.execution_observer,
            observability=self.context.observability,
        )
        closer = Resource(
            kind=ResourceKind.CELERY,
            name="jobs",
            manager=closing(lambda: asyncio.to_thread(service.close)),
        )
        return service, (closer,)

    def _inline(self) -> _Built:
        context = self.context
        timer = context.timer
        can_wait = timer is not None or context.can_wait_in_process
        if timer is None:
            timer = AsyncioJobTimer(
                context.settings.shutdown, execution_observer=context.execution_observer
            )
            if can_wait and not context.settings.shutdown.is_waiting:
                _log.warning(CompositionEvent.INLINE_JOBS_HELD_IN_MEMORY)
        service = InlineJobTransport(
            context.factory,
            context.executor,
            timer=timer,
            can_wait_in_process=can_wait,
            execution_observer=context.execution_observer,
        )
        resources = (Resource(kind=ResourceKind.TIMER, name="jobs", manager=closing(timer.close)),)
        if context.jobs:
            policies = context.settings.describe_retries(service.redelivery, context.jobs)
            _log.info(JobEvent.RETRY_POLICIES_DESCRIBED, extra={JobKey.RETRY_POLICIES: policies})
        return service, resources

    def _celery(self) -> _Built:
        return self._celery_over(self._celery_config())

    def _sqs(self) -> _Built:
        from loom.jobs.aws.sqs import build_transport

        try:
            return build_transport(self.context), ()
        except MissingExtraError as exc:
            raise JobTransportError(
                "app.job_service is sqs, but the loom[aws] extra is not installed"
            ) from exc

    def _named(self, name: str) -> _Built:
        builtin = _BUILTIN_JOB_TRANSPORTS.get(name)
        if builtin is not None:
            return builtin(self)
        if ":" not in name:
            raise JobTransportError(
                f"app.job_service {name!r} names no job transport: use "
                f"{', '.join(_BUILTIN_JOB_TRANSPORTS)} or a module:Class reference"
            )
        transport_type = cast(Callable[[JobTransportContext], JobTransport], import_symbol(name))
        return transport_type(self.context), ()

    def _routed(
        self, default: str
    ) -> tuple[JobTransport, Mapping[str, JobTransport], tuple[Resource, ...]]:
        """Build the default transport and routes for the configured Celery queues."""
        context = self.context
        if default == "celery" or not context.config.has("celery.queues"):
            transport, resources = self._named(default)
            return transport, {}, resources
        celery_cfg = self._celery_config()
        queues = [queue for queue in celery_cfg.queues if queue != celery_cfg.task_default_queue]
        served = tuple(
            job for job in context.jobs if context.settings.options_for(job).queue not in queues
        )
        transport, resources = JobTransports(replace(context, jobs=served))._named(default)
        if not queues:
            return transport, {}, resources
        celery, closers = self._celery_over(celery_cfg)
        return transport, dict.fromkeys(queues, celery), (*resources, *closers)

    def _implicit(self) -> _Built:
        """Today's rule without ``app.job_service``: Celery when configured and installed."""
        configured = self.context.config.has(ConfigSection.CELERY)
        installed = configured or importlib.util.find_spec("celery") is not None
        if installed:
            warnings.warn(
                "app.job_service is not set: the job service follows the celery section. "
                "Set app.job_service to inline or celery; the implicit choice is deprecated.",
                DeprecationWarning,
                stacklevel=4,
            )
        if not configured:
            if installed:
                warnings.warn(
                    "Celery config section is missing — falling back to InlineJobTransport. "
                    "Add a 'celery' section to your config to suppress this.",
                    stacklevel=4,
                )
            return self._inline()
        try:
            celery_cfg = self._celery_config()
        except JobTransportError:
            return self._inline()
        return self._celery_over(celery_cfg)


_BUILTIN_JOB_TRANSPORTS: Final[Mapping[str, Callable[[JobTransports], _Built]]] = {
    "inline": JobTransports._inline,
    "celery": JobTransports._celery,
    "sqs": JobTransports._sqs,
}
"""Each built-in transport by name; its section is the one named alike."""


def configure_job_service(
    ctx: ConfigContext,
    result: Kernel,
    observability: Observability | None,
    *,
    transport: str | None = None,
    jobs: tuple[type[Job[Any]], ...] = (),
    callbacks: tuple[type[JobCallback], ...] = (),
    settings: JobSettings,
    aws: AwsClients,
    can_wait_in_process: bool = True,
) -> tuple[Resource, ...]:
    """Register the ``JobService`` in the container, ``APPLICATION`` scoped.

    With *transport* (``app.job_service``) set, that transport serves every queue
    but those ``celery.queues`` declares, which a
    :class:`~loom.core.job.service.JobService` sends to Celery.
    Without it, :class:`~loom.celery.service.CeleryJobTransport` is registered
    when a ``celery`` section is present and the ``loom[celery]`` extra is
    installed, :class:`~loom.jobs.inline.InlineJobTransport` otherwise. A
    ``JobService`` a caller's DI module already registered is kept.

    Args:
        ctx: Resolved configuration context.
        result: Kernel runtime carrying container, factory and executor.
        observability: Observability runtime the transports trace
            with, or ``None``.
        transport: ``app.job_service``: a built-in name or ``module:Class``.
        jobs: The discovered jobs.
        callbacks: The discovered job callbacks.
        settings: Each job's settings in this application.
        aws: The application's AWS clients, which the SQS transport takes its client from.
        can_wait_in_process: Whether the inline service may hold delayed jobs in memory;
            without it the inline service refuses every delay, and its timer
            runs only the jobs dispatched with none. A
            :class:`~loom.core.job.timer.JobTimer` already bound in the container
            is used either way, delays included.

    Returns:
        One resource per built transport that owns something to close.

    Raises:
        JobTransportError: When *transport* names no transport, or Celery or
            SQS is needed without its extra installed.
        SQSQueueConfigError: When SQS serves a job whose queue has no URL,
            or whose FIFO queue it names no ``__group_by__`` for.
    """
    if result.container.is_registered(JobService):
        return ()
    context = JobTransportContext(
        config=ctx,
        aws=aws,
        factory=result.factory,
        executor=result.executor,
        execution_observer=result.execution_observer,
        observability=observability,
        jobs=jobs,
        callbacks=DispatchableCallbacks(callbacks),
        settings=settings,
        timer=result.container.resolve(JobTimer)
        if result.container.is_registered(JobTimer)
        else None,
        can_wait_in_process=can_wait_in_process,
    )
    default, routes, resources = JobTransports(context).build(transport)
    service = JobService(
        default,
        factory=context.factory,
        executor=context.executor,
        routes=routes,
        settings=context.settings,
        callbacks=context.callbacks,
    )
    result.container.register(JobService, lambda: service, scope=Scope.APPLICATION)
    return resources
