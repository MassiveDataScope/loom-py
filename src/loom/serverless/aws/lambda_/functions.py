"""``lambda.functions``: several Lambdas served from one configuration.

``app.entry`` (or ``LOOM__APP__ENTRY``) names the function a deployment
serves, and its ``trigger`` what invokes it. An ``http`` function serves the
interfaces it lists, a Python one by its class name and a YAML one by its
``app.rest.interfaces`` key; a ``jobs`` function runs the loom jobs of a queue;
an ``eventbridge``, ``s3``, ``sns`` or ``schedule`` function runs the job it
declares for each event, invoked directly or through a ``queue``.

Beside its ``trigger``, a function declares what the deployment gives it:
``memory_mb``, ``timeout_s``, ``architecture``, ``ephemeral_storage_mb`` and
``log_retention_days``; ``lambda.defaults`` completes what it leaves out.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from enum import StrEnum
from typing import Annotated, Literal, Self

import msgspec

from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.config.keys import INTERPOLATION
from loom.core.config.loader import convert_section
from loom.core.identity import RESERVED_ATTRIBUTE_PREFIX
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import RedactedMap
from loom.jobs.aws.queue import QueueConfig

_SECTION = "lambda.functions"
_FIFO_BATCH_LIMIT = 10
_VISIBILITY_PER_TIMEOUT = 6
"""AWS's advice for a queue a function consumes: six times its timeout, plus the batching window."""
_RETRIES = ("maximum_retry_attempts", "maximum_event_age_s")
DEFAULT_MAXIMUM_RETRY_ATTEMPTS = 2
"""Retries of a direct trigger's failed event when undeclared, Lambda's own default."""
DEFAULT_MAXIMUM_EVENT_AGE_S = 21600
"""Age past which a direct trigger's event goes unrun to its destination, Lambda's default."""


class HttpTrigger(
    LoomFrozenStruct,
    frozen=True,
    kw_only=True,
    forbid_unknown_fields=True,
    tag="http",
    tag_field="source",
):
    """API Gateway requests to the ``interfaces`` listed.

    ``auth`` has the ``app.rest.auth`` schema and replaces it for the function.
    """

    interfaces: Annotated[tuple[str, ...], msgspec.Meta(min_length=1)]
    auth: RedactedMap | None = None

    def served(self, _where: str, _ctx: ConfigContext | None = None) -> list[str]:
        """The interfaces that only this trigger of the deployment may serve."""
        return [repr(interface) for interface in self.interfaces]


class QueueMapping(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The event source mapping of a trigger whose messages arrive through a queue.

    ``name`` is a key of ``sqs.queues`` and ``batch_size`` at most 10 on a FIFO
    queue. The mapping always reports batch item failures: loom settles each
    message and reports the ones the queue must deliver again.
    """

    name: str
    batch_size: Annotated[int, msgspec.Meta(ge=1, le=10000)] | None = None
    batching_window_s: Annotated[int, msgspec.Meta(ge=0, le=300)] | None = None
    max_concurrency: Annotated[int, msgspec.Meta(ge=2, le=1000)] | None = None

    def served(self, where: str, ctx: ConfigContext | None = None) -> list[str]:
        """The exclusive queue resource, after validating batching settings at *where*."""
        self._check_batching(where, ctx)
        return [f"queue {self.name!r}"]

    def queue_in(self, queues: Mapping[str, QueueConfig], where: str) -> QueueConfig:
        """Return the ``sqs.queues`` entry this mapping names.

        Raises:
            ConfigError: When ``sqs.queues`` has no such key.
        """
        if self.name not in queues:
            declared = ", ".join(sorted(queues)) or "none"
            raise ConfigError(
                f"{where}.queue.name must name the queue it consumes, "
                f"a key of sqs.queues (declared: {declared})"
            )
        return queues[self.name]

    def check_queue_type(self, queue: QueueConfig, where: str) -> None:
        """Refuse the settings Lambda accepts on a FIFO queue only in provisioned mode."""
        if not queue.is_fifo:
            return
        if (self.batch_size or 0) > _FIFO_BATCH_LIMIT:
            raise ConfigError(
                f"{where}.queue.batch_size ({self.batch_size}) is over {_FIFO_BATCH_LIMIT}, "
                f"the most Lambda takes from FIFO queue {self.name!r}"
            )
        if self.batching_window_s:
            raise ConfigError(
                f"{where}.queue.batching_window_s does not apply to FIFO queue {self.name!r}"
            )

    def _check_batching(self, where: str, ctx: ConfigContext | None) -> None:
        if (self.batch_size or 0) <= 10 or self.batching_window_s:
            return
        queues = ctx.raw("sqs.queues") if ctx is not None else None
        written = queues.get(self.name) if isinstance(queues, dict) else None
        url = written.get("url") if isinstance(written, dict) else None
        if isinstance(url, str):
            self.check_queue_type(QueueConfig(url=url), where)
        raise ConfigError(f"{where}.queue.batch_size over 10 needs batching_window_s >= 1")


class JobsTrigger(
    LoomFrozenStruct,
    frozen=True,
    kw_only=True,
    forbid_unknown_fields=True,
    tag="jobs",
    tag_field="source",
):
    """The ``JobEnvelope`` messages ``SQSJobTransport`` sends to a queue."""

    queue: QueueMapping | None = None
    """The queue it consumes; ``None`` is refused when the configuration loads."""

    def served(self, where: str, ctx: ConfigContext | None = None) -> list[str]:
        """The queue this trigger serves, required at *where*."""
        if self.queue is None:
            raise ConfigError(
                f"{where}: a jobs function must declare trigger.queue, "
                "the sqs.queues entry it consumes"
            )
        return self.queue.served(where, ctx)


class TriggerIdentity(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The caller an event trigger's job runs as, written as values."""

    subject: Annotated[str, msgspec.Meta(min_length=1)]
    roles: tuple[str, ...] = ()
    attributes: dict[str, str] = msgspec.field(default_factory=dict)


class EventTrigger(
    LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True, tag_field="source"
):
    """Run ``job`` for each event of the source, as the system ``identity`` declared here.

    The identity is required: no automatic change runs without an actor, and
    the audit log records it as the actor of every change the job makes.

    Invoked directly, the deployment configures ``maximum_retry_attempts``
    and ``maximum_event_age_s`` of the asynchronous invocation; with a
    ``queue`` block, the event source mapping in between instead.
    """

    job: str
    identity: TriggerIdentity
    queue: QueueMapping | None = None
    maximum_retry_attempts: Annotated[int, msgspec.Meta(ge=0, le=2)] | None = None
    maximum_event_age_s: Annotated[int, msgspec.Meta(ge=60, le=21600)] | None = None

    @property
    def is_queued(self) -> bool:
        """Whether the events arrive through a queue: a ``queue`` block is declared."""
        return self.queue is not None

    @property
    def via(self) -> str | None:
        """``"sqs"`` when the events arrive through a queue, else ``None``, for the manifest."""
        return "sqs" if self.is_queued else None

    def written_values(self) -> Iterator[str]:
        """The job and every identity value, to refuse a placeholder among them."""
        yield self.job
        yield self.identity.subject
        yield from self.identity.roles
        for name, value in self.identity.attributes.items():
            yield name
            yield value

    def served(self, where: str, ctx: ConfigContext | None = None) -> list[str]:
        """The exclusive resources this trigger serves, after validation at *where*."""
        self._check_event_trigger(where)
        return [] if self.queue is None else self.queue.served(where, ctx)

    def _check_event_trigger(self, where: str) -> None:
        self._refuse_retries_when_queued(where)
        self._refuse_placeholders(where)
        self._refuse_reserved_attributes(where)

    def _refuse_retries_when_queued(self, where: str) -> None:
        """Lambda's retry settings belong to a direct trigger; SQS retries a queued one."""
        if not self.is_queued:
            return
        for key in _RETRIES:
            if getattr(self, key) is not None:
                raise ConfigError(f"{where}.{key} applies to a direct trigger only")

    def _refuse_placeholders(self, where: str) -> None:
        """The job and the identity are fixed values, never resolved from the environment."""
        if any(INTERPOLATION in value for value in self.written_values()):
            raise ConfigError(
                f"{where}: job and identity must be written as values, not placeholders"
            )

    def _refuse_reserved_attributes(self, where: str) -> None:
        """Only loom writes an attribute under its reserved prefix, such as the delegated actor."""
        reserved = sorted(
            n for n in self.identity.attributes if n.startswith(RESERVED_ATTRIBUTE_PREFIX)
        )
        if reserved:
            raise ConfigError(
                f"{where}.identity.attributes: {', '.join(reserved)} is reserved to loom "
                f"(the {RESERVED_ATTRIBUTE_PREFIX} prefix)"
            )


class EventBridgeTrigger(EventTrigger, frozen=True, kw_only=True, tag="eventbridge"):
    """An EventBridge rule's events: the job's payload is each event's ``detail``."""


class S3Trigger(EventTrigger, frozen=True, kw_only=True, tag="s3"):
    """An S3 bucket's notifications: one job per object, its payload an ``S3Object``."""


class SnsTrigger(EventTrigger, frozen=True, kw_only=True, tag="sns"):
    """An SNS topic's notifications: the job's payload is each ``Message``, a JSON object."""


class ScheduleTrigger(EventTrigger, frozen=True, kw_only=True, tag="schedule"):
    """An EventBridge Scheduler schedule: the job's payload is the schedule's input."""


Trigger = HttpTrigger | JobsTrigger | EventBridgeTrigger | S3Trigger | SnsTrigger | ScheduleTrigger


class Architecture(StrEnum):
    """The instruction set a function runs on."""

    ARM64 = "arm64"
    X86_64 = "x86_64"


LogRetentionDays = Literal[
    1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731,
    1096, 1827, 2192, 2557, 2922, 3288, 3653,
]  # fmt: skip
"""The retention periods CloudWatch Logs accepts, in days."""


class FunctionConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """What the deployment gives a function; ``None`` leaves a value to the deployment tool.

    Attributes:
        memory_mb: Memory, and the CPU that comes with it.
        timeout_s: How long one invocation may run.
        architecture: The instruction set it runs on.
        ephemeral_storage_mb: The size of its ``/tmp``.
        log_retention_days: How long CloudWatch Logs keeps its log group.
    """

    memory_mb: Annotated[int, msgspec.Meta(ge=128, le=10240)] | None = None
    timeout_s: Annotated[int, msgspec.Meta(ge=1, le=1800)] | None = None
    architecture: Architecture | None = None
    ephemeral_storage_mb: Annotated[int, msgspec.Meta(ge=512, le=10240)] | None = None
    log_retention_days: LogRetentionDays | None = None

    def with_defaults(self, defaults: FunctionConfig) -> Self:
        """This configuration, each undeclared field taken from *defaults*."""
        undeclared = {
            key: getattr(defaults, key)
            for key in FunctionConfig.__struct_fields__
            if getattr(self, key) is None
        }
        return msgspec.structs.replace(self, **undeclared)


class LambdaFunction(FunctionConfig, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """One function: what invokes it and what the deployment gives it."""

    trigger: Trigger

    @property
    def queue_mapping(self) -> QueueMapping | None:
        """The mapping of the queue that invokes this function; ``None`` when no queue does."""
        trigger = self.trigger
        return None if isinstance(trigger, HttpTrigger) else trigger.queue

    def consumed(self, queue: QueueConfig, name: str) -> QueueConfig:
        """*queue* as function *name* consumes it: its visibility timeout derived when undeclared.

        The derived one is six times ``timeout_s`` plus the mapping's
        ``batching_window_s``; without a ``timeout_s`` nothing is derived.

        Raises:
            ConfigError: When the mapping exceeds FIFO limits or the queue's
                visibility timeout is under this function's ``timeout_s``.
        """
        mapping = self.queue_mapping
        if mapping is None:
            return queue
        mapping.check_queue_type(queue, f"{_SECTION}.{name}.trigger")
        if self.timeout_s is None:
            return queue
        derived = _VISIBILITY_PER_TIMEOUT * self.timeout_s + (mapping.batching_window_s or 0)
        visibility = queue.visibility_timeout_s
        if visibility is None:
            return msgspec.structs.replace(queue, visibility_timeout_s=derived)
        if visibility < self.timeout_s:
            raise ConfigError(
                f"sqs.queues.{mapping.name}.visibility_timeout_s ({visibility}) is under "
                f"{_SECTION}.{name}.timeout_s ({self.timeout_s}): Lambda refuses the event "
                f"source mapping. Remove it from sqs.queues.{mapping.name} or sqs.queue_defaults "
                f"to derive {_VISIBILITY_PER_TIMEOUT} x timeout_s + batching_window_s "
                f"({derived}), or raise it"
            )
        return queue


class LambdaConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``lambda`` section; ``handler`` is the import path every function's deployment runs.

    ``defaults`` completes what each function of ``functions`` leaves out.
    """

    handler: str | None = None
    defaults: FunctionConfig = msgspec.field(default_factory=FunctionConfig)
    functions: dict[str, LambdaFunction] = msgspec.field(default_factory=dict)

    @property
    def has_job_triggers(self) -> bool:
        """Whether a declared function runs or consumes a discovered job."""
        return any(
            isinstance(function.trigger, (EventTrigger, JobsTrigger))
            for function in self.functions.values()
        )

    def deployed_functions(self, function: str | None = None) -> dict[str, LambdaFunction]:
        """The functions a deployment takes, by name: every one, sorted, or *function* alone.

        Raises:
            ConfigError: When no function is declared, or none is called *function*.
        """
        if not self.functions:
            raise ConfigError(f"{_SECTION} declares no function to deploy")
        if function is not None:
            return {function: self.named_function(function)}
        return {name: self.functions[name] for name in sorted(self.functions)}

    def consumed_queues(self, queues: Mapping[str, QueueConfig]) -> dict[str, QueueConfig]:
        """*queues* as the declared functions consume them; a queue no function consumes, as given.

        Raises:
            ConfigError: When a mapping names an undeclared queue, exceeds FIFO
                limits, or consumes a queue with insufficient visibility.
        """
        consumed = dict(queues)
        for name, function in self.functions.items():
            mapping = function.queue_mapping
            if mapping is None:
                continue
            queue = mapping.queue_in(consumed, f"{_SECTION}.{name}.trigger")
            consumed[mapping.name] = function.consumed(queue, name)
        return consumed

    @classmethod
    def declared_in(cls, ctx: ConfigContext) -> LambdaConfig:
        """Decode ``lambda`` as written, ``defaults`` applied to every function.

        Raises:
            ConfigError: When a function declares an unknown key, a value out
                of range, a trigger key of another source, a queued trigger a
                retry key, a placeholder in its ``job`` or ``identity``, a
                ``batch_size`` over 10 without a ``batching_window_s`` (reported
                as a FIFO limit when the written queue URL is FIFO), or an
                interface or a queue another function serves.
        """
        config = cls._unresolved(ctx)
        owners: dict[str, str] = {}
        for name, function in config.functions.items():
            for item in function.trigger.served(f"{_SECTION}.{name}.trigger", ctx):
                owner = owners.setdefault(item, name)
                if owner != name:
                    raise ConfigError(
                        f"{item} is served by both {_SECTION}.{owner} and {_SECTION}.{name}"
                    )
        functions = {
            name: function.with_defaults(config.defaults)
            for name, function in config.functions.items()
        }
        return msgspec.structs.replace(config, functions=functions)

    @classmethod
    def _unresolved(cls, ctx: ConfigContext) -> LambdaConfig:
        """``lambda`` as written: another function's ``auth`` may name secrets this one cannot read.

        Only the function served resolves its own ``auth``, through its section path.
        """
        raw = ctx.raw(ConfigSection.LAMBDA)
        if raw is None:
            return cls()
        return convert_section(raw, ConfigSection.LAMBDA, cls)

    def served_trigger(
        self, function: str | None, entry: str | None
    ) -> tuple[str | None, Trigger | None]:
        """The function served and its trigger: *function*, else the one *entry* names.

        ``(None, None)`` when neither names a declared function: HTTP, every interface.

        Raises:
            ConfigError: When *function* names no declared function.
        """
        name = function if function is not None or entry not in self.functions else entry
        if name is None:
            return None, None
        return name, self.named_function(name).trigger

    def named_function(self, name: str) -> LambdaFunction:
        """The function *name* declared in this configuration.

        Raises:
            ConfigError: When no function is called *name*.
        """
        function = self.functions.get(name)
        if function is None:
            declared = ", ".join(self.functions) or "none"
            raise ConfigError(f"{_SECTION} declares no function {name!r} (declared: {declared})")
        return function


def source_of(trigger: msgspec.Struct) -> str:
    """The ``source`` *trigger* declares: its tag in the union."""
    return str(type(trigger).__struct_config__.tag)
