"""Unified observability configuration structs for all Loom modules."""

from __future__ import annotations

import msgspec

from loom.core.config import ConfigContext, ConfigSection
from loom.core.config.observability import OtelConfig
from loom.core.logger.settings import LogSettings
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn


class PrometheusConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Prometheus scrape endpoint configuration.

    Args:
        path: HTTP path where ``/metrics`` is served. Used by REST services
            that mount the scrape endpoint on an existing FastAPI app.
        port: Port for the standalone HTTP scrape server. Used by long-running
            streaming processes that have no existing HTTP server.
            ``None`` disables the standalone server (default).
        bind_address: Network interface the standalone scrape server binds to.
            Defaults to ``"127.0.0.1"`` (loopback only). Set to ``"0.0.0.0"``
            only when the Prometheus scraper cannot reach the pod via loopback.
    """

    path: str = "/metrics"
    port: int | None = None
    bind_address: str = "127.0.0.1"


_DEFAULT_SCRAPE = PrometheusConfig()


class LogObservabilityConfig(LogSettings, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Log backend configuration: the format and level, and whether lifecycle events are logged.

    Args:
        enabled: Configure logging and write lifecycle events as log records.
            Defaults to ``True``.
    """

    enabled: bool = True


class OtelObservabilityConfig(
    LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True
):
    """OpenTelemetry traces and logs backend configuration.

    Args:
        enabled: Enable the OTEL observer. Defaults to ``False``.
        export_logs: Bridge log records to the OTEL Logs SDK so logs
            reach the same collector as traces. Requires the OTEL SDK to be
            installed. Defaults to ``False``.
        config: OTLP exporter configuration. Required when ``enabled`` is
            ``True`` and an endpoint is needed.
    """

    enabled: bool = False
    export_logs: bool = False
    config: OtelConfig | None = None

    @property
    def exports_logs(self) -> bool:
        """Whether the log records are exported: OTEL is on and asks for it."""
        return self.enabled and self.export_logs


class PrometheusObservabilityConfig(
    LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True
):
    """Prometheus metrics backend configuration.

    Args:
        enabled: Enable the Prometheus lifecycle adapter. Defaults to ``False``.
        pushgateway_url: Pushgateway URL for batch jobs. When ``None``,
            metrics are served on ``/metrics`` (suitable for long-running
            services). When set, metrics are pushed at runner shutdown.
        config: Scrape endpoint configuration.
        public: Whether the scrape endpoint of an HTTP application answers
            callers without credentials when the application authenticates.
            Defaults to ``True``.
    """

    enabled: bool = False
    pushgateway_url: Dsn | None = None
    config: PrometheusConfig | None = None
    public: bool = True

    @property
    def scrape_port(self) -> int | None:
        """Return the standalone scrape port when enabled without a Pushgateway."""
        if not self.enabled or self.pushgateway_url is not None or self.config is None:
            return None
        return self.config.port

    @property
    def scrape_address(self) -> str:
        """Return the standalone scrape address, defaulting to loopback."""
        return (self.config if self.config is not None else _DEFAULT_SCRAPE).bind_address


class ObservabilityConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    """Top-level observability configuration shared by all Loom runners.

    Compose this struct inside any runner config under an ``observability``
    field to get unified log + OTEL + Prometheus support from YAML.

    Args:
        log: Log format, level and lifecycle records.
        otel: OpenTelemetry traces and logs backend settings.
        prometheus: Prometheus metrics backend settings.
        execution_observers: ``module:Class`` references to the application's
            own execution observers: classes with ``on_event(event)`` that
            receive every ``ExecutionEvent``, including ``JOB_FAILED`` and
            ``JOB_ABANDONED`` with its ``reason``. Each is built with no
            arguments and runs after loom's own. A failing observer is logged
            and never breaks the run. ``on_event`` may be called from any
            thread.

    Example::

        class MyRuntimeConfig(LoomFrozenStruct, frozen=True, kw_only=True):
            observability: ObservabilityConfig = msgspec.field(
                default_factory=ObservabilityConfig
            )
    """

    log: LogObservabilityConfig = msgspec.field(default_factory=LogObservabilityConfig)
    otel: OtelObservabilityConfig = msgspec.field(default_factory=OtelObservabilityConfig)
    prometheus: PrometheusObservabilityConfig = msgspec.field(
        default_factory=PrometheusObservabilityConfig
    )
    execution_observers: tuple[str, ...] = ()

    @classmethod
    def from_context(cls, ctx: ConfigContext) -> ObservabilityConfig:
        """Read the ``observability`` section of *ctx*; the defaults when it is absent.

        Raises:
            ConfigError: When the section does not convert.
        """
        return ctx.section_or_default(ConfigSection.OBSERVABILITY, cls, cls())


__all__ = [
    "LogObservabilityConfig",
    "ObservabilityConfig",
    "OtelConfig",
    "OtelObservabilityConfig",
    "PrometheusConfig",
    "PrometheusObservabilityConfig",
]
