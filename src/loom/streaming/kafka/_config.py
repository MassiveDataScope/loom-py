"""Typed Kafka configuration contracts."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final, Literal, TypeAlias

import msgspec

from loom.connections.aws import AwsSecretReader
from loom.core.config import ConfigResolver
from loom.core.config.application import LoadedConfig
from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import RedactedMap, Secret, reveal_for_driver
from loom.core.routing import DefaultingRouteResolver, LogicalRef

KafkaConfigValue: TypeAlias = str | int | float | bool

_CONSUMER_QUEUE_DEFAULTS: Final[dict[str, KafkaConfigValue]] = {
    "queued.max.messages.kbytes": 8192,
    "fetch.queue.backoff.ms": 10,
}


class KafkaSecuritySettings(
    LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True
):
    """Optional Kafka security settings.

    Attributes:
        protocol: Kafka security protocol.
        sasl_mechanism: Optional SASL mechanism.
        sasl_username: Optional SASL username.
        sasl_password: Optional SASL password.
        ssl_ca_location: Optional CA file path.
    """

    protocol: Literal["PLAINTEXT", "SSL", "SASL_SSL", "SASL_PLAINTEXT"]
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: Secret[str] | None = None
    ssl_ca_location: str | None = None

    def to_confluent_config(self) -> dict[str, KafkaConfigValue]:
        """Compile security settings to Confluent-compatible keys.

        Returns:
            String-keyed Confluent security configuration mapping.
        """

        password = None if self.sasl_password is None else self.sasl_password.reveal()
        return _without_none(
            {
                "security.protocol": self.protocol,
                "sasl.mechanism": self.sasl_mechanism,
                "sasl.username": self.sasl_username,
                "sasl.password": password,
                "ssl.ca.location": self.ssl_ca_location,
            }
        )


class ProducerSettings(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Typed Kafka producer settings.

    Attributes:
        brokers: Kafka broker addresses.
        client_id: Producer client identifier.
        topic: Optional default physical topic for a logical output.
        security: Optional security configuration.
        extra: Optional extra Confluent settings.
    """

    brokers: tuple[str, ...]
    client_id: str | None = None
    topic: str | None = None
    security: KafkaSecuritySettings | None = None
    extra: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)

    def to_confluent_config(self) -> dict[str, KafkaConfigValue]:
        """Compile settings to a Confluent-compatible config mapping.

        Returns:
            String-keyed Confluent configuration mapping.

        Raises:
            InvalidValue: If ``extra`` redefines a typed configuration key.
        """

        managed = {
            "bootstrap.servers": _broker_list(self.brokers),
            **_without_none({"client.id": self.client_id}),
            **(self.security.to_confluent_config() if self.security else {}),
        }
        return _merge_extra_config(managed, reveal_for_driver(self.extra))

    def topic_for(self, ref: str | LogicalRef) -> str:
        """The physical topic of logical output *ref*: ``topic`` when set, else *ref* itself."""
        return self.topic or LogicalRef.of(ref).ref


class ConsumerSettings(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Typed Kafka consumer settings.

    Attributes:
        brokers: Kafka broker addresses.
        group_id: Consumer group identifier.
        topics: Topics to subscribe to.
        auto_offset_reset: Offset reset policy.
        batch_size: Maximum records returned by one batch consume call.
            Defaults to 500.
        poll_backoff_ms: Milliseconds to back off after an empty batch consume
            before polling again.  Defaults to 50.
        commit_keepalive_ms: Maximum milliseconds between offset commits per
            partition.  Member-less consumer groups expire committed offsets
            after ``offsets.retention.minutes`` (default 7 days), so idle
            partitions re-commit their watermark periodically to refresh
            retention.  Defaults to 30 minutes.
        delivery: Delivery semantics, required.  ``"at_least_once"`` commits
            an offset once its record is written; ``"at_most_once"`` lets
            Kafka auto-commit offsets.
        security: Optional security configuration.
        extra: Optional extra Confluent settings.
    """

    brokers: tuple[str, ...]
    group_id: str
    topics: tuple[str, ...]
    delivery: Literal["at_least_once", "at_most_once"]
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    batch_size: int = 500
    poll_backoff_ms: int = 50
    commit_keepalive_ms: int = 1_800_000
    security: KafkaSecuritySettings | None = None
    extra: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)

    def __post_init__(self) -> None:
        """Validate batch consumption parameters.

        Raises:
            InvalidValue: If ``batch_size`` or ``poll_backoff_ms`` is not
                greater than zero.
        """
        if self.batch_size < 1:
            raise InvalidValue("ConsumerSettings.batch_size must be greater than zero.")
        if self.poll_backoff_ms < 1:
            raise InvalidValue("ConsumerSettings.poll_backoff_ms must be greater than zero.")
        if self.commit_keepalive_ms < 1:
            raise InvalidValue("ConsumerSettings.commit_keepalive_ms must be greater than zero.")

    def to_confluent_config(self) -> dict[str, KafkaConfigValue]:
        """Compile settings to a Confluent-compatible config mapping.

        ``enable.auto.commit`` is derived from ``delivery``:
        ``"at_most_once"`` maps to ``True`` and ``"at_least_once"`` to
        ``False``.

        The pre-fetch queue is bounded by default, as librdkafka's own bound
        holds several times the memory for the same throughput:
        ``queued.max.messages.kbytes`` is 8192 and ``fetch.queue.backoff.ms``
        is 10. The two go together: a small queue drains quickly, and with
        librdkafka's 1000 ms back-off on a full queue throughput halves.
        ``extra`` may override either.

        Returns:
            String-keyed Confluent configuration mapping.

        Raises:
            InvalidValue: If ``extra`` redefines a typed configuration key.
        """

        managed = {
            "bootstrap.servers": _broker_list(self.brokers),
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": self.delivery == "at_most_once",
            **(self.security.to_confluent_config() if self.security else {}),
        }
        return {
            **_CONSUMER_QUEUE_DEFAULTS,
            **_merge_extra_config(managed, reveal_for_driver(self.extra)),
        }

    def topics_for(self, ref: str | LogicalRef) -> tuple[str, ...]:
        """The physical topics of logical input *ref*: ``topics`` when set, else *ref* itself."""
        return self.topics or (LogicalRef.of(ref).ref,)


class KafkaSettings(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Typed Kafka settings loaded from a YAML config section.

    Args:
        producer: Optional producer settings.
        consumer: Optional consumer settings.
        producers: Named producer settings keyed by logical output reference.
        consumers: Named consumer settings keyed by logical input reference.
    """

    producer: ProducerSettings | None = None
    consumer: ConsumerSettings | None = None
    producers: dict[str, ProducerSettings] = msgspec.field(default_factory=dict)
    consumers: dict[str, ConsumerSettings] = msgspec.field(default_factory=dict)

    def producer_for(self, ref: str | LogicalRef) -> ProducerSettings:
        """Resolve producer settings by logical reference with default fallback.

        Args:
            ref: Logical output reference.

        Returns:
            Specific producer settings when present, otherwise the common
            producer settings.

        Raises:
            KeyError: If neither a specific nor common producer is configured.
        """

        resolver = DefaultingRouteResolver(
            default=self.producer,
            overrides=self.producers,
            kind="Kafka producer config",
        )
        return resolver.resolve(ref)

    def consumer_for(self, ref: str | LogicalRef) -> ConsumerSettings:
        """Resolve consumer settings by logical reference with default fallback.

        Args:
            ref: Logical input reference.

        Returns:
            Specific consumer settings when present, otherwise the common
            consumer settings.

        Raises:
            KeyError: If neither a specific nor common consumer is configured.
        """

        resolver = DefaultingRouteResolver(
            default=self.consumer,
            overrides=self.consumers,
            kind="Kafka consumer config",
        )
        return resolver.resolve(ref)

    def consumer_key_for(self, ref: str | LogicalRef) -> str:
        """Name the field :meth:`consumer_for` resolves *ref* from.

        Args:
            ref: Logical input reference.

        Returns:
            ``"consumers.<ref>"`` when a specific consumer is configured for
            *ref*, otherwise ``"consumer"``; both relative to this section.
        """
        logical = LogicalRef.of(ref).ref
        return f"consumers.{logical}" if logical in self.consumers else "consumer"


def load_kafka_settings(
    *config_files: str,
    section_name: str = "kafka",
    resolvers: Sequence[ConfigResolver] = (),
) -> KafkaSettings:
    """Load Kafka settings from YAML as an application's configuration.

    The files load through :meth:`~loom.core.config.application.LoadedConfig.from_sources`
    with the built-in resolvers: merged left to right, a directory standing
    for ``base.yaml`` and the ``LOOM_ENV`` overlay, the default config
    directory when none is given, and the ``LOOM__*`` variables last.

    Args:
        *config_files: Local paths, cloud URIs or config directories.
        section_name: Dot-separated config section path. Defaults to
            ``"kafka"``.
        resolvers: Resolvers for custom placeholders, registered before the
            built-in ones; a resolver named like a built-in one replaces it.

    Returns:
        Validated Kafka settings.

    Raises:
        loom.core.config.ConfigError: If files cannot be loaded, the section
            is missing, or the section fails validation.
    """

    loaded = LoadedConfig.from_sources(
        *config_files, resolvers=resolvers, secret_reader=AwsSecretReader()
    )
    return loaded.config.section(section_name, KafkaSettings)


def _merge_extra_config(
    config: dict[str, KafkaConfigValue],
    extra: dict[str, KafkaConfigValue],
) -> dict[str, KafkaConfigValue]:
    """Merge extra Kafka config without allowing silent key override.

    Args:
        config: Base typed configuration.
        extra: Extra user-provided configuration values.

    Raises:
        InvalidValue: If ``extra`` redefines a typed configuration key.
    """

    duplicate_keys = set(config).intersection(extra)
    if duplicate_keys:
        ordered_keys = ", ".join(sorted(duplicate_keys))
        raise InvalidValue(f"extra contains keys already managed by typed settings: {ordered_keys}")
    return {**config, **extra}


def _broker_list(brokers: tuple[str, ...]) -> str:
    """Return Confluent bootstrap server string."""
    return ",".join(brokers)


def _without_none(
    values: dict[str, KafkaConfigValue | None],
) -> dict[str, KafkaConfigValue]:
    """Return a copy without unset optional values."""
    return {key: value for key, value in values.items() if value is not None}
