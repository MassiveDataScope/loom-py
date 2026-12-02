"""Shared OpenTelemetry configuration objects used by Loom runtimes."""

from __future__ import annotations

import warnings
from collections.abc import Mapping
from enum import StrEnum
from urllib.parse import urlparse

import msgspec

from loom.core.config.errors import ConfigError
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, RedactedMap

_V1_LOGS_SUFFIX = "/v1/logs"
_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}

DEFAULT_SERVICE_NAME = "loom"
"""The Resource's ``service.name`` when neither the configuration nor the application names one."""

SAMPLERS: frozenset[str] = frozenset(
    {
        "always_on",
        "always_off",
        "traceidratio",
        "parentbased_always_on",
        "parentbased_always_off",
        "parentbased_traceidratio",
    }
)
"""Sampler names accepted by :attr:`OtelConfig.sampler`."""


def _is_local_endpoint(endpoint: str) -> bool:
    return (urlparse(endpoint).hostname or "") in _LOCAL_HOSTS


class OtelLogVariable(StrEnum):
    """The process variables that configure OTLP log transport."""

    ENDPOINT = "OTEL_EXPORTER_OTLP_ENDPOINT"
    LOGS_ENDPOINT = "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"
    PROTOCOL = "OTEL_EXPORTER_OTLP_PROTOCOL"
    LOGS_PROTOCOL = "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL"


class OtelConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """OpenTelemetry SDK/exporter configuration.

    Args:
        service_name: Resource attribute ``service.name``; when absent, the application's
            name, else ``loom``.
        tracer_name: Tracer instrumentation name.
        tracer_version: Optional tracer instrumentation version.
        protocol: OTLP protocol (``http/protobuf`` or ``grpc``).
        endpoint: OTLP endpoint URI. When absent, uses global OTel runtime defaults.
        insecure: Exporter transport mode when supported by protocol/exporter.
        headers: Exporter request headers (vendor auth/tags).
        resource_attributes: Additional OTel resource attributes.
        span_attributes: Static span attributes added to all spans emitted by this observer.
        exporter_kwargs: Extra keyword args passed through to OTLP exporter.
        span_processor_kwargs: Extra keyword args passed through to BatchSpanProcessor.
        adopt_host_id_generator: Installs Loom's trace-id generator on the
            already-installed ``TracerProvider`` so streaming messages get
            end-to-end traces. Host spans are unaffected — the generator
            delegates to the default random generator whenever no Loom trace
            id is active. Only meaningful when ``endpoint`` is empty; Loom's
            own provider always gets the generator.
        sampler: Sampler name, one of :data:`SAMPLERS`. Applied to Loom's own
            provider only: with an empty ``endpoint`` the host sampler decides.
        sampler_ratio: Sampled fraction for the ratio-based samplers. Because
            the OTEL trace id *is* the message trace id, the decision is stable
            from ingestion to death and across services, so a sampled message
            yields a complete trace and an unsampled one yields none.
        max_span_links: Upper bound on the links a batch span carries. When the
            bound is hit the span is marked with ``loom.links_truncated``.
    """

    service_name: str | None = None
    tracer_name: str = "loom"
    tracer_version: str = ""
    protocol: str = "http/protobuf"
    endpoint: Dsn | None = None
    insecure: bool = False
    headers: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    resource_attributes: dict[str, str] = {}
    span_attributes: dict[str, str] = {}
    exporter_kwargs: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    span_processor_kwargs: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    adopt_host_id_generator: bool = False
    sampler: str = "parentbased_always_on"
    sampler_ratio: float = 1.0
    max_span_links: int = 128

    def resolve_service_name(self, app_name: str | None) -> str:
        """The Resource's ``service.name``: the configured one, else *app_name*, else ``loom``."""
        return self.service_name or app_name or DEFAULT_SERVICE_NAME

    @property
    def span_protocol(self) -> str:
        """Use gRPC when configured and HTTP/protobuf otherwise."""
        return "grpc" if self.protocol == "grpc" else "http/protobuf"

    def log_endpoint(self, variables: Mapping[str, str]) -> str | None:
        """Read the logs endpoint override or derive it from the generic OTLP endpoint."""
        env_endpoint = variables.get(OtelLogVariable.LOGS_ENDPOINT, "").strip()
        if env_endpoint:
            return env_endpoint

        configured = "" if self.endpoint is None else self.endpoint.reveal()
        endpoint = variables.get(OtelLogVariable.ENDPOINT, configured).strip()
        if not endpoint:
            return None
        if endpoint.endswith("/v1/traces"):
            return endpoint[: -len("/v1/traces")] + _V1_LOGS_SUFFIX
        if endpoint.endswith(_V1_LOGS_SUFFIX):
            return endpoint
        return endpoint.rstrip("/") + _V1_LOGS_SUFFIX

    def log_protocol(self, variables: Mapping[str, str]) -> str:
        """Read the logs-specific, generic or configured OTLP protocol, in that order."""
        env_protocol = variables.get(OtelLogVariable.LOGS_PROTOCOL, "").strip()
        if env_protocol:
            return env_protocol
        return variables.get(OtelLogVariable.PROTOCOL, self.protocol).strip()

    def validate(self) -> None:
        """Validate the transport protocol, the sampler, and the link bound.

        Raises:
            ConfigError: If protocol is unsupported.
            ConfigError: If the sampler name is unknown, the sampled ratio is
                outside ``[0.0, 1.0]``, or the link bound is not positive.
        """
        if self.protocol not in {"http/protobuf", "grpc"}:
            raise ConfigError(
                "observability.otel_config.protocol must be either 'http/protobuf' or 'grpc'."
            )
        if self.sampler not in SAMPLERS:
            raise ConfigError(
                f"observability.otel_config.sampler must be one of {sorted(SAMPLERS)}."
            )
        if not 0.0 <= self.sampler_ratio <= 1.0:
            raise ConfigError("observability.otel_config.sampler_ratio must be within [0.0, 1.0].")
        if self.max_span_links < 1:
            raise ConfigError("observability.otel_config.max_span_links must be >= 1.")
        if (
            self.insecure
            and self.endpoint is not None
            and not _is_local_endpoint(str(self.endpoint))
        ):
            warnings.warn(
                f"OtelConfig.insecure=True on non-local endpoint {self.endpoint!r}."
                " Set insecure=False for production deployments.",
                UserWarning,
                stacklevel=2,
            )


__all__ = ["SAMPLERS", "OtelConfig"]
