"""OpenTelemetry wiring — tracer construction, log correlation, log export.

Only ``opentelemetry-api`` is imported at module scope. The SDK and the OTLP
exporters are extras-only, so every import that touches them is deferred to the
call that needs them and guarded with an actionable error.

Spans are not opened here: they are opened by
:class:`~loom.core.observability.observability.Observability`, the only place
that owns one lexical scope covering both ends of a unit of work.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from importlib import import_module
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from opentelemetry import trace
from opentelemetry._logs import SeverityNumber
from opentelemetry.trace import Tracer
from opentelemetry.util.types import Attributes

from loom.core.config.observability import DEFAULT_SERVICE_NAME, OtelConfig, OtelLogVariable
from loom.core.environment import process_variables
from loom.core.errors import InvalidValue
from loom.core.log_names import LogField
from loom.core.logger.formats import RecordFields
from loom.core.logger.identity import LogIdentity
from loom.core.logger.install import EXPORT_HANDLER_NAME
from loom.core.model.redaction import reveal_for_driver
from loom.core.observability.diagnostic import ObservabilityEvent, ObservabilityKey
from loom.core.observability.protocol import SpanFlusher
from loom.core.plugins.optional import MissingExtraError

if TYPE_CHECKING:
    from opentelemetry.sdk._logs import LoggerProvider
    from opentelemetry.sdk._logs.export import LogRecordExporter
    from opentelemetry.sdk.trace.sampling import Sampler

    from loom.core.observability.otel_ids import RatioDrop

_OTEL_EXTRA: Final = "etl-otel"
_ERR_MISSING_SDK = (
    "OTEL span and log export requires 'opentelemetry-sdk'. "
    "Install it with: pip install 'loom-py[etl-otel]'"
)
_log = logging.getLogger(__name__)

_RATIO_SAMPLERS: Final = frozenset({"traceidratio", "parentbased_traceidratio"})
_INSTRUMENTATION_SCOPE: Final = "loom"
_NANOSECONDS_PER_SECOND: Final = 1_000_000_000

_SEVERITIES: Final = MappingProxyType(
    {
        logging.NOTSET: SeverityNumber.UNSPECIFIED,
        logging.DEBUG: SeverityNumber.DEBUG,
        logging.INFO: SeverityNumber.INFO,
        logging.WARNING: SeverityNumber.WARN,
        logging.ERROR: SeverityNumber.ERROR,
        logging.CRITICAL: SeverityNumber.FATAL,
    }
)
"""The severity of each standard level; its name is the severity text."""


_EXPORTERS: Final = {
    ("span", "grpc"): ("grpc.trace_exporter", "OTLPSpanExporter"),
    ("span", "http/protobuf"): ("http.trace_exporter", "OTLPSpanExporter"),
    ("log", "grpc"): ("grpc._log_exporter", "OTLPLogExporter"),
    ("log", "http/protobuf"): ("http._log_exporter", "OTLPLogExporter"),
}


class OtelExport:
    """Build private tracers and log handlers from one OTLP configuration."""

    def __init__(self, config: OtelConfig, *, service_name: str = DEFAULT_SERVICE_NAME) -> None:
        self.config = config
        self.service_name = service_name

    @staticmethod
    def _exporter_class(signal: Literal["span", "log"], protocol: str) -> type[Any]:
        """Load an exporter on demand for the given signal and resolved protocol.

        Raises:
            InvalidValue: If the protocol is unsupported.
            MissingExtraError: If the exporter cannot be imported.
        """
        exporter = _EXPORTERS.get((signal, protocol))
        if exporter is None:
            raise InvalidValue("OTLP protocol must be 'http/protobuf' or 'grpc'.")
        module_suffix, class_name = exporter
        module_name = f"opentelemetry.exporter.otlp.proto.{module_suffix}"
        try:
            module = import_module(module_name)
            try:
                return cast("type[Any]", getattr(module, class_name))
            except AttributeError:
                path = getattr(module, "__file__", None)
                raise ImportError(
                    f"cannot import name {class_name!r} from {module_name!r} "
                    f"({path or 'unknown location'})",
                    name=module_name,
                    path=path,
                ) from None
        except ImportError as exc:
            raise MissingExtraError(__name__, _OTEL_EXTRA, exc.name) from exc

    def build_tracer(self) -> tuple[Tracer, SpanFlusher | None]:
        """Build the tracer Loom opens its spans on, and the exporter to flush.

        Where spans go and what trace ids they get are orthogonal. ``endpoint``
        chooses the first: a configured endpoint builds a ``TracerProvider``
        private to Loom, never installed globally, so Loom exports its own spans
        without taking ownership of the process-wide provider; an empty endpoint
        shares whatever provider the host installed — a proxy that resolves lazily
        when there is none yet.

        ``adopt_host_id_generator`` chooses the second when the provider is not
        Loom's. Loom's own provider always gets the generator, which is what makes
        a message's trace id the OTEL trace id from ingestion to death.

        Returns:
            The tracer, and the provider to force-flush when Loom owns one.

        Raises:
            ConfigError: If the protocol is unsupported.
            MissingExtraError: If its OTLP exporter package is not installed.
            ImportError: If ``opentelemetry-sdk`` is not installed.
        """
        config = self.config
        config.validate()
        if config.endpoint is None:
            return self._host_tracer(), None

        exporter = self._build_exporter()
        try:
            from opentelemetry.sdk.resources import SERVICE_NAME, Resource
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import BatchSpanProcessor
        except ImportError as exc:
            raise ImportError(_ERR_MISSING_SDK) from exc

        from loom.core.observability.otel_ids import LoomMessageIdGenerator

        resource_attrs = {
            SERVICE_NAME: self.service_name,
            **config.resource_attributes,
        }
        provider = TracerProvider(
            resource=Resource.create(resource_attrs),
            id_generator=LoomMessageIdGenerator(),
            sampler=self.sampler(),
        )
        provider.add_span_processor(
            BatchSpanProcessor(exporter, **reveal_for_driver(config.span_processor_kwargs))
        )
        tracer = provider.get_tracer(config.tracer_name, config.tracer_version or None)
        return tracer, provider

    def ratio_drop(self) -> RatioDrop | None:
        """Return what Loom's own ratio sampler drops.

        Returns:
            ``None`` with the host's provider, with a sampler that is not
            ratio based, or with a ratio that drops nothing.

        Raises:
            ImportError: If ``opentelemetry-sdk`` is not installed.
        """
        config = self.config
        if (
            config.endpoint is None
            or config.sampler not in _RATIO_SAMPLERS
            or config.sampler_ratio >= 1
        ):
            return None

        from opentelemetry.sdk.trace.sampling import TraceIdRatioBased

        from loom.core.observability.otel_ids import RatioDrop

        return RatioDrop(bound=TraceIdRatioBased(config.sampler_ratio).bound)

    def _host_tracer(self) -> Tracer:
        """Return a tracer from the host-installed provider, adopting ids on request.

        Without adoption the host's random trace ids stand, so a message cannot be
        followed end to end. That is a legitimate choice — Loom does not mutate
        another library's provider behind its owner's back — but it is silent, so
        it is announced once at startup.
        """
        config = self.config
        provider = trace.get_tracer_provider()
        if not config.adopt_host_id_generator:
            _log.info(
                ObservabilityEvent.HOST_ID_GENERATOR_KEPT,
                extra={ObservabilityKey.PROVIDER: type(provider).__name__},
            )
            return trace.get_tracer(config.tracer_name, config.tracer_version or None)

        from loom.core.observability.otel_ids import adopt_host_id_generator

        adopt_host_id_generator(provider)
        return provider.get_tracer(config.tracer_name, config.tracer_version or None)

    def _build_exporter(self) -> Any:
        config = self.config
        endpoint = "" if config.endpoint is None else config.endpoint.reveal()
        kwargs: dict[str, Any] = {
            "endpoint": endpoint,
            **reveal_for_driver(config.exporter_kwargs),
        }
        if config.headers:
            kwargs["headers"] = reveal_for_driver(config.headers)
        protocol = config.span_protocol
        exporter_cls = self._exporter_class("span", protocol)
        if protocol == "grpc":
            kwargs["insecure"] = config.insecure
        return exporter_cls(**kwargs)

    def build_log_export(
        self,
        identity: LogIdentity,
        *,
        exporter: LogRecordExporter | None = None,
    ) -> OtelLogHandler:
        """Build the stdlib log handler that exports OTEL logs, with a provider of its own.

        Like Loom's tracer provider, the logger provider is private to the handler and never
        installed globally. The handler is not attached to the root logger: pass it to
        :meth:`~loom.core.logger.settings.LogSettings.install`, which attaches it.

        Args:
            identity: The process the records come from; its service, version and environment
                are the Resource's.
            exporter: Optional pre-built log record exporter. When omitted, one is
                built from this export configuration.

        Returns:
            The export handler.

        Raises:
            ImportError: If ``opentelemetry-sdk`` is not installed.
            ConfigError: If the configured protocol is unsupported.
            MissingExtraError: If its OTLP exporter package is not installed.
        """
        config = self.config
        config.validate()
        try:
            from opentelemetry.sdk._logs import LoggerProvider
            from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
            from opentelemetry.sdk.resources import SERVICE_NAME, Resource
        except ImportError as exc:
            raise ImportError(_ERR_MISSING_SDK) from exc

        log_exporter = exporter or self._build_log_exporter()
        process = {
            key: value for key, value in identity.fields().items() if key != LogField.RUNTIME
        }
        provider = LoggerProvider(
            resource=Resource.create(
                {**process, SERVICE_NAME: self.service_name, **config.resource_attributes}
            )
        )
        provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))
        return OtelLogHandler(provider, identity)

    def _build_log_exporter(self) -> LogRecordExporter:
        config = self.config
        kwargs: dict[str, Any] = {**reveal_for_driver(config.exporter_kwargs)}
        log_variables = {
            name.value: value
            for name in OtelLogVariable
            if (value := process_variables.configured_variable(name.value)) is not None
        }
        endpoint = config.log_endpoint(log_variables)
        if endpoint is not None:
            kwargs["endpoint"] = endpoint
        if config.headers:
            kwargs["headers"] = reveal_for_driver(config.headers)

        protocol = config.log_protocol(log_variables)
        exporter_cls = self._exporter_class("log", protocol)
        if protocol == "grpc":
            kwargs["insecure"] = config.insecure
        return cast("LogRecordExporter", exporter_cls(**kwargs))

    def sampler(self) -> Sampler:
        """Build the sampler for Loom's own tracer provider.

        The ratio samplers decide on the low bits of the trace id, and the trace id
        is the message's — stable from the Kafka header through every node to the
        terminal span and across services. The decision is therefore identical at
        every hop: complete traces for a sampled subset, never partial traces for
        all.

        Returns:
            The sampler named by ``config.sampler``.
        """
        from opentelemetry.sdk.trace.sampling import (
            ALWAYS_OFF,
            ALWAYS_ON,
            ParentBased,
            TraceIdRatioBased,
        )

        builders: dict[str, Callable[[float], Sampler]] = {
            "always_on": lambda _: ALWAYS_ON,
            "always_off": lambda _: ALWAYS_OFF,
            "traceidratio": TraceIdRatioBased,
            "parentbased_always_on": lambda _: ParentBased(ALWAYS_ON),
            "parentbased_always_off": lambda _: ParentBased(ALWAYS_OFF),
            "parentbased_traceidratio": lambda ratio: ParentBased(TraceIdRatioBased(ratio)),
        }
        return builders[self.config.sampler](self.config.sampler_ratio)


class OtelLogHandler(logging.Handler):
    """Export each record through the OpenTelemetry Logs API, with no exception.

    The body is the record's message and the attributes are its fields as loom's formats
    write them, under their own names: a ``Secret`` is masked, an object is its type name
    and no private attribute of the record is exported. The provider's ``Resource`` carries
    the service, its version and the environment; the process's runtime, which is known
    only after the provider is built, is an attribute of each record. Inside a recording
    span neither of its ids is an attribute: the Logs API takes them from the context. The
    exception is never handed over, so the SDK adds no ``exception.message``: the
    attributes hold its type, its code and its stack.

    Closing the handler shuts the provider down, which the standard library does for every
    handler when the process exits.

    Args:
        provider: The provider the records are emitted through.
        identity: The process the records come from, for its runtime.
    """

    def __init__(self, provider: LoggerProvider, identity: LogIdentity) -> None:
        super().__init__()
        self.set_name(EXPORT_HANDLER_NAME)
        self._provider = provider
        self._logger = provider.get_logger(_INSTRUMENTATION_SCOPE)
        self._identity = identity

    def emit(self, record: logging.LogRecord) -> None:
        """Emit *record* with its fields rendered and no exception; a failure is handled."""
        try:
            view = RecordFields(record)
            attributes = view.fields()
            attributes[LogField.RUNTIME.value] = self._identity.runtime.value
            if LogField.SPAN_ID in attributes:
                del attributes[LogField.TRACE_ID], attributes[LogField.SPAN_ID]
            stack = view.stack
            if stack is not None:
                attributes[LogField.EXCEPTION_STACKTRACE.value] = stack
            severity = _SEVERITIES[view.standard_level]
            self._logger.emit(
                timestamp=int(record.created * _NANOSECONDS_PER_SECOND),
                severity_number=severity,
                severity_text=severity.name,
                body=view.message,
                attributes=cast("Attributes", attributes),
            )
        except Exception:
            self.handleError(record)

    def flush(self) -> None:
        """Flush the provider's processors."""
        self._provider.force_flush()

    def close(self) -> None:
        """Shut the provider down."""
        self._provider.shutdown()
        super().close()


__all__ = ["OtelExport", "OtelLogHandler"]
