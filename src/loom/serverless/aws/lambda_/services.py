"""``services``: several deployed services from one configuration.

``app.entry`` (or ``LOOM__APP__ENTRY``) names the service a deployment
serves, its ``runtime`` where it runs, its ``trigger`` what invokes it and its
``stores`` the stores it uses. An ``http`` service serves the interfaces it
lists, a Python one by its class name and a YAML one by its
``app.rest.interfaces`` key; a ``jobs`` service runs the loom jobs of a queue;
an ``eventbridge``, ``s3``, ``sns`` or ``schedule`` service runs the job it
declares for each event, invoked directly or through a ``queue``.

The ``runtime`` names its ``kind`` and what the deployment gives it.
``services.defaults`` is no service: by kind of runtime, it completes what each
service leaves out.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterator, Mapping
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Final, Literal, Self

import msgspec

from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.config.keys import FASTAPI_ENTRY, INTERPOLATION
from loom.core.config.loader import convert_section
from loom.core.identity import RESERVED_ATTRIBUTE_PREFIX
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import RedactedMap
from loom.core.store_key import SETTINGS_KEY, store_key
from loom.jobs.aws.queue import QueueConfig

if TYPE_CHECKING:
    from loom.core.environment import Environment

DEFAULTS_KEY: Final = "defaults"
"""The reserved key of ``services`` holding what every service shares."""
DEFAULT_HANDLER: Final = "entry.app"
"""The handler of an application that declares none."""
_SERVICE_NAME: Final = re.compile(r"[A-Za-z_]\w*", re.ASCII)
_FIFO_BATCH_LIMIT = 10
_VISIBILITY_PER_TIMEOUT = 6
"""AWS's advice for a queue a function consumes: six times its timeout, plus the batching window."""
_RETRIES = ("maximum_retry_attempts", "maximum_event_age_s")
DEFAULT_MAXIMUM_RETRY_ATTEMPTS = 2
"""Retries of a direct trigger's failed event when undeclared, Lambda's own default."""
DEFAULT_MAXIMUM_EVENT_AGE_S = 21600
"""Age past which a direct trigger's event goes unrun to its destination, Lambda's default."""


class Exposure(StrEnum):
    """From where an HTTP service is meant to be reached."""

    PRIVATE = "private"
    INTERNET = "internet"


class HttpTrigger(
    LoomFrozenStruct,
    frozen=True,
    kw_only=True,
    forbid_unknown_fields=True,
    tag="http",
    tag_field="source",
):
    """API Gateway requests to the ``interfaces`` listed, to the login, or to both.

    ``login`` serves the routes of ``app.rest.login``, which only one service may do.
    ``auth`` has the ``app.rest.auth`` schema and replaces it for the service.
    ``exposure`` only tells the deployment whether the service is meant to be
    reached from the internet: every route and its authentication stay as declared.
    """

    interfaces: tuple[str, ...] = ()
    login: bool = False
    auth: RedactedMap | None = None
    exposure: Exposure = Exposure.PRIVATE

    def served(self, where: str, _ctx: ConfigContext | None = None) -> list[str]:
        """The interfaces and the login that only this trigger of the deployment may serve.

        Raises:
            ConfigError: When it serves nothing.
        """
        if not self.interfaces and not self.login:
            raise ConfigError(f"{where} must list 'interfaces', set 'login: true', or both")
        return [*map(repr, self.interfaces), *(["the login"] if self.login else [])]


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
                f"{where}: a jobs service must declare trigger.queue, "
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


class RuntimeKind(StrEnum):
    """What a service can run on."""

    LAMBDA = "lambda"

    @classmethod
    def check(cls, written: object, where: str) -> None:
        """Refuse the kind *written* at *where* when loom does not serve it.

        Raises:
            ConfigError: Naming the only kind there is.
        """
        if written not in tuple(cls):
            raise ConfigError(
                f"{where} must be {cls.LAMBDA}, the only kind of runtime, not {written!r}"
            )


class LambdaServiceRuntime(
    FunctionConfig,
    frozen=True,
    kw_only=True,
    forbid_unknown_fields=True,
    tag=RuntimeKind.LAMBDA.value,
    tag_field="kind",
):
    """A service that runs on AWS Lambda, and what its function is given."""

    @property
    def kind(self) -> RuntimeKind:
        """The ``kind`` this runtime is declared with."""
        return RuntimeKind.LAMBDA


class LambdaDefaults(FunctionConfig, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """What every service on Lambda shares.

    Attributes:
        handler: The import path each function runs, one for the application.
    """

    handler: str = DEFAULT_HANDLER


class ServiceDefaults(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``services.defaults`` block: what the services of each kind of runtime share."""

    lambda_: LambdaDefaults = msgspec.field(name="lambda", default_factory=LambdaDefaults)

    @classmethod
    def from_written(cls, written: dict[str, Any], environment: Environment) -> ServiceDefaults:
        """Decode the block as written.

        Raises:
            ConfigError: When the block declares a service, a kind of runtime
                loom does not serve, or an invalid setting.
        """
        where = f"{ConfigSection.SERVICES}.{DEFAULTS_KEY}"
        if "runtime" in written or "trigger" in written:
            raise ConfigError(
                f"{where} is reserved for what every service shares, so no service can take "
                "that name"
            )
        for kind in written:
            RuntimeKind.check(kind, f"a key of {where}")
        return convert_section(written, where, cls, environment=environment)


class Service(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """One service: where it runs, what invokes it, and the stores and secrets it uses.

    ``stores`` are the only ones the service opens, and tell the deployment
    what to give it access to. A store left out fails the use case or job
    that uses it, with :class:`~loom.core.errors.StoreNotOpened`. ``secrets``
    are, by name under ``secrets``, the only ones it opens; reading another
    fails with :class:`~loom.core.errors.SecretNotGranted`.
    """

    runtime: LambdaServiceRuntime
    trigger: Trigger
    stores: tuple[str, ...] = ()
    secrets: tuple[str, ...] = ()

    @classmethod
    def from_written(cls, name: str, written: dict[str, Any], environment: Environment) -> Service:
        """Decode the service *name* as written.

        Raises:
            ConfigError: When its name is no Python identifier or the one that
                serves FastAPI, its kind of runtime is not one loom serves, or a
                key is unknown, missing or invalid.
        """
        where = f"{ConfigSection.SERVICES}.{name}"
        if not _SERVICE_NAME.fullmatch(name):
            raise ConfigError(f"{where} must be named by a Python identifier")
        if name == FASTAPI_ENTRY:
            raise ConfigError(
                f"{where} is reserved: app.entry {name!r} serves the application with FastAPI, "
                "so it could not name this service"
            )
        runtime = written.get("runtime")
        if isinstance(runtime, dict):
            RuntimeKind.check(runtime.get("kind"), f"{where}.runtime.kind")
        return convert_section(written, where, cls, environment=environment)

    def with_defaults(self, defaults: ServiceDefaults) -> Service:
        """This service, what its runtime leaves out taken from *defaults*."""
        return msgspec.structs.replace(self, runtime=self.runtime.with_defaults(defaults.lambda_))

    def check_stores(self, name: str, declared: Collection[str]) -> None:
        """Refuse a store of service *name* that is repeated or not among *declared*.

        Raises:
            ConfigError: Naming the store, and ``stores.settings`` as reserved.
        """
        where = f"{ConfigSection.SERVICES}.{name}.stores"
        for store in self.stores:
            key = store_key(store, owner=where)
            if key not in declared:
                raise ConfigError(
                    f"{where} names {key!r}, which is no key of {ConfigSection.STORES} "
                    f"(declared: {', '.join(sorted(declared)) or 'none'})"
                )
            if self.stores.count(store) > 1:
                raise ConfigError(f"{where} names {key!r} more than once")

    @property
    def queue_mapping(self) -> QueueMapping | None:
        """The mapping of the queue that invokes this service; ``None`` when no queue does."""
        trigger = self.trigger
        return None if isinstance(trigger, HttpTrigger) else trigger.queue

    def consumed(self, queue: QueueConfig, name: str) -> QueueConfig:
        """*queue* as service *name* consumes it: its visibility timeout derived when undeclared.

        The derived one is six times ``timeout_s`` plus the mapping's
        ``batching_window_s``; without a ``timeout_s`` nothing is derived.

        Raises:
            ConfigError: When the mapping exceeds FIFO limits or the queue's
                visibility timeout is under this service's ``timeout_s``.
        """
        mapping = self.queue_mapping
        if mapping is None:
            return queue
        mapping.check_queue_type(queue, f"{ConfigSection.SERVICES}.{name}.trigger")
        timeout = self.runtime.timeout_s
        if timeout is None:
            return queue
        derived = _VISIBILITY_PER_TIMEOUT * timeout + (mapping.batching_window_s or 0)
        visibility = queue.visibility_timeout_s
        if visibility is None:
            return msgspec.structs.replace(queue, visibility_timeout_s=derived)
        if visibility < timeout:
            raise ConfigError(
                f"sqs.queues.{mapping.name}.visibility_timeout_s ({visibility}) is under "
                f"{ConfigSection.SERVICES}.{name}.runtime.timeout_s ({timeout}): "
                "Lambda refuses the event source mapping. Remove it from "
                f"sqs.queues.{mapping.name} or sqs.queue_defaults to derive "
                f"{_VISIBILITY_PER_TIMEOUT} x timeout_s + batching_window_s "
                f"({derived}), or raise it"
            )
        return queue


class ServicesConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``services`` section: each service by name, beside the reserved ``defaults``."""

    HANDLER_KEY: ClassVar[str] = f"{ConfigSection.SERVICES}.{DEFAULTS_KEY}.lambda.handler"

    defaults: ServiceDefaults = msgspec.field(default_factory=ServiceDefaults)
    services: dict[str, Service] = msgspec.field(default_factory=dict)

    @property
    def has_job_triggers(self) -> bool:
        """Whether a declared service runs or consumes a discovered job."""
        return any(
            isinstance(service.trigger, (EventTrigger, JobsTrigger))
            for service in self.services.values()
        )

    def deployed_services(self, service: str | None = None) -> dict[str, Service]:
        """The services a deployment takes, by name: every one, sorted, or *service* alone.

        Raises:
            ConfigError: When no service is declared, or none is called *service*.
        """
        if not self.services:
            raise ConfigError(f"{ConfigSection.SERVICES} declares no service to deploy")
        if service is not None:
            return {service: self.named_service(service)}
        return {name: self.services[name] for name in sorted(self.services)}

    def consumed_queues(self, queues: Mapping[str, QueueConfig]) -> dict[str, QueueConfig]:
        """*queues* as the declared services consume them; a queue no service consumes, as given.

        Raises:
            ConfigError: When a mapping names an undeclared queue, exceeds FIFO
                limits, or consumes a queue with insufficient visibility.
        """
        consumed = dict(queues)
        for name, service in self.services.items():
            mapping = service.queue_mapping
            if mapping is None:
                continue
            queue = mapping.queue_in(consumed, f"{ConfigSection.SERVICES}.{name}.trigger")
            consumed[mapping.name] = service.consumed(queue, name)
        return consumed

    @classmethod
    def declared_in(cls, ctx: ConfigContext) -> ServicesConfig:
        """Decode ``services`` as written, ``defaults`` applied to every service.

        Raises:
            ConfigError: When a service is called ``defaults``, ``fastapi`` or
                by no Python identifier, names a kind of runtime loom does not
                serve or a store that is undeclared, repeated or ``settings``,
                declares an unknown key, a value out of range, a trigger key of
                another source, a queued trigger a retry key, a placeholder in
                its ``job`` or ``identity``, a ``batch_size`` over 10 without a
                ``batching_window_s`` (reported as a FIFO limit when the
                written queue URL is FIFO), or an interface or a queue another
                service serves.
        """
        config = cls._unresolved(ctx)
        owners: dict[str, str] = {}
        stores = ctx.raw(ConfigSection.STORES)
        declared = stores.keys() - {SETTINGS_KEY} if isinstance(stores, dict) else ()
        for name, service in config.services.items():
            service.check_stores(name, declared)
            for item in service.trigger.served(f"{ConfigSection.SERVICES}.{name}.trigger", ctx):
                owner = owners.setdefault(item, name)
                if owner != name:
                    raise ConfigError(
                        f"{item} is served by both {ConfigSection.SERVICES}.{owner} "
                        f"and {ConfigSection.SERVICES}.{name}"
                    )
        services = {
            name: service.with_defaults(config.defaults)
            for name, service in config.services.items()
        }
        return msgspec.structs.replace(config, services=services)

    @classmethod
    def _unresolved(cls, ctx: ConfigContext) -> ServicesConfig:
        """``services`` as written, since a service cannot read every secret the others name.

        Only the service served resolves its own ``auth``, through its section path.
        """
        raw = ctx.raw(ConfigSection.SERVICES)
        if raw is None:
            return cls()
        environment = ctx.environment
        blocks = convert_section(
            raw, ConfigSection.SERVICES.value, dict[str, dict[str, Any]], environment=environment
        )
        defaults = ServiceDefaults.from_written(blocks.pop(DEFAULTS_KEY, {}), environment)
        services = {
            name: Service.from_written(name, block, environment) for name, block in blocks.items()
        }
        return cls(defaults=defaults, services=services)

    def served_trigger(
        self, service: str | None, entry: str | None
    ) -> tuple[str | None, Trigger | None]:
        """The service served and its trigger: *service*, else the one *entry* names.

        ``(None, None)`` when neither names a declared service: HTTP, every interface.

        Raises:
            ConfigError: When *service* names no declared service.
        """
        name = service if service is not None or entry not in self.services else entry
        if name is None:
            return None, None
        return name, self.named_service(name).trigger

    def named_service(self, name: str) -> Service:
        """The service *name* declared in this configuration.

        Raises:
            ConfigError: When no service is called *name*.
        """
        service = self.services.get(name)
        if service is None:
            declared = ", ".join(self.services) or "none"
            raise ConfigError(
                f"{ConfigSection.SERVICES} declares no service {name!r} (declared: {declared})"
            )
        return service


def source_of(trigger: msgspec.Struct) -> str:
    """The ``source`` *trigger* declares: its tag in the union."""
    return str(type(trigger).__struct_config__.tag)
