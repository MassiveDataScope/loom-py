"""Observability — shared fan-out engine for all Loom modules.

The tracer factory is imported lazily from ``from_config``: it reaches the
OpenTelemetry SDK and OTLP exporters, which ship as extras only. Keeping that
import out of module scope is what lets ``loom.core.observability`` be imported
with nothing but ``opentelemetry-api`` installed.

Loom never calls ``set_tracer_provider``. The OTEL *context* is global, the
*provider* is not: a span from Loom's own provider therefore nests correctly
under a host span (logfire, an operator agent) and correctly parents the host
spans opened inside it, with each provider exporting only its own spans. That
is what lets Loom coexist with a host SDK without owning anything global.
"""

from __future__ import annotations

import logging
from collections.abc import Generator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager, nullcontext
from functools import partial
from time import perf_counter
from typing import TYPE_CHECKING, Self, TextIO

from opentelemetry.context import Context
from opentelemetry.trace import Link, NoOpTracer, Span, Tracer, get_current_span, use_span

from loom.core.config.errors import ConfigError
from loom.core.config.observability import DEFAULT_SERVICE_NAME, OtelConfig
from loom.core.environment import Environment
from loom.core.log_names import LogField
from loom.core.logger.identity import LogIdentity, LogRuntime
from loom.core.logger.subject import SubjectHasher
from loom.core.observability.config import (
    ObservabilityConfig,
)
from loom.core.observability.diagnostic import ObservabilityEvent
from loom.core.observability.event import LifecycleEvent, Scope
from loom.core.observability.observer.log import LogLifecycleObserver
from loom.core.observability.observer.noop import NoopObserver
from loom.core.observability.prometheus_loader import prometheus_island
from loom.core.observability.protocol import (
    LifecycleObserver,
    SelectiveObserver,
    SpanFlusher,
)
from loom.core.observability.span import (
    LoomSpan,
    SpanIdentity,
    elapsed_ms,
)
from loom.core.observability.topology import ROOT_SCOPES
from loom.core.tracing.context import active_trace_id, get_trace_id

if TYPE_CHECKING:
    from loom.core.observability.otel_ids import RatioDrop


class Observability:
    """Shared observability for all Loom modules.

    Emits :class:`~loom.core.observability.event.LifecycleEvent` to every
    registered observer. Observer failures are logged and discarded — they
    never interrupt the main execution path.

    Spans are opened on the injected tracer. No tracer means no tracing at
    all: an injected no-op tracer, with no lookup of the ambient provider.

    A span emits only its ``ERROR`` event when no observer listens to its scope
    and either the tracer is a no-op one or it is the root of a trace Loom's
    ratio sampler drops.

    Use :meth:`from_config` to build an instance from YAML-parsed config.
    Use :meth:`noop` in tests and environments without observability.

    Args:
        observers: Sequence of lifecycle observers to fan events out to.
        tracer: Tracer every span is opened on. Defaults to a no-op tracer.

    Example::

        runtime = Observability.from_config(config.observability)

        with runtime.span(Scope.USE_CASE, "CreateOrder", trace_id=tid):
            result = use_case.execute(command)
    """

    def __init__(
        self,
        observers: Sequence[LifecycleObserver],
        *,
        tracer: Tracer | None = None,
        _scrape_port: int | None = None,
        _scrape_addr: str = "127.0.0.1",
        _span_flusher: SpanFlusher | None = None,
        _max_span_links: int = 128,
        _log_identity: LogIdentity | None = None,
        _ratio_drop: RatioDrop | None = None,
    ) -> None:
        self._observers = tuple(observers)
        self._log_identity = _log_identity or LogIdentity(environment=Environment.TEST)
        self._tracer: Tracer = tracer if tracer is not None else NoOpTracer()
        self._scrape_port = _scrape_port
        self._scrape_addr = _scrape_addr
        self._scrape_server_started = False
        self._span_flusher = _span_flusher
        self._max_span_links = _max_span_links
        self._log = logging.getLogger(__name__)
        self._selective = tuple(
            obs for obs in self._observers if isinstance(obs, SelectiveObserver)
        )
        self._traces = not isinstance(self._tracer, NoOpTracer)
        self._ratio_drop = _ratio_drop if self._traces else None
        self._always_observed = len(self._selective) < len(self._observers) or (
            self._traces and self._ratio_drop is None
        )

    def running_as(self, runtime: LogRuntime) -> None:
        """Write the log records of this process as emitted by *runtime*."""
        self._log_identity.run_as(runtime)

    @property
    def log_runtime(self) -> LogRuntime:
        """Return the process identity currently used to label log records."""
        return self._log_identity.runtime

    @property
    def observers(self) -> tuple[LifecycleObserver, ...]:
        """Return the configured observer chain."""
        return self._observers

    @property
    def tracer(self) -> Tracer:
        """Return the tracer every span of this runtime is opened on."""
        return self._tracer

    @property
    def max_span_links(self) -> int:
        """Return the upper bound on the links one batch span may carry."""
        return self._max_span_links

    def start_scrape_server(self) -> None:
        """Start a standalone Prometheus HTTP scrape server on the configured port.

        No-op when no port is configured or the server is already running.
        Intended for long-running streaming processes that have no existing
        HTTP server to mount ``/metrics`` on. Safe to call multiple times.

        Raises:
            MissingExtraError: If the Prometheus extra is unavailable.
            OSError: If the port is already in use by another process.
        """
        if self._scrape_port is None or self._scrape_server_started:
            return
        prometheus_island().start_http_server(self._scrape_port, addr=self._scrape_addr)
        self._scrape_server_started = True

    def emit(self, event: LifecycleEvent) -> None:
        """Emit one lifecycle event to all registered observers.

        Observer failures are caught, logged at WARNING, and discarded.

        Use this for genuinely unpaired events only: anything with a start and
        an end belongs in :meth:`span` or :meth:`open_span`, which also open
        the matching OTEL span.

        Args:
            event: Lifecycle event to dispatch.
        """
        self._dispatch(event)

    def _flush_root(self, scope: Scope) -> None:
        """Drain Loom's own span exporter once a root-scope span has ended.

        A batch processor would otherwise still be holding the spans of a
        short-lived process — an ETL run, a job — when it exits. Only Loom's
        own provider is drained: a host-owned provider is not Loom's to drive.
        """
        if self._span_flusher is not None and scope in ROOT_SCOPES:
            self._span_flusher.force_flush()

    def _dispatch(self, event: LifecycleEvent) -> None:
        """Forward one event to each observer with isolated failures."""
        for obs in self._observers:
            try:
                obs.on_event(event)
            except Exception:
                self._report_failure(obs, event.scope)

    def _report_failure(self, observer: object, scope: Scope) -> None:
        self._log.warning(
            ObservabilityEvent.OBSERVER_FAILED,
            extra={LogField.OBSERVER: type(observer).__name__, LogField.SCOPE: scope},
            exc_info=True,
        )

    def _is_observed(self, scope: Scope) -> bool:
        """Whether a *scope* span may have a receiver; a failing observer counts as one."""
        if self._always_observed:
            return True
        for obs in self._selective:
            try:
                if obs.listens_to(scope):
                    return True
            except Exception:
                self._report_failure(obs, scope)
                return True
        return False

    def _dropped_span(self, trace_id: str | None, *, root: bool) -> Span | None:
        """The stand-in for a span that would start a dropped trace, else ``None``."""
        if self._ratio_drop is None:
            return None
        if not root and get_current_span().get_span_context().is_valid:
            return None
        return self._ratio_drop.dropped_span(get_trace_id() if trace_id is None else trace_id)

    def span(
        self,
        scope: Scope,
        name: str,
        *,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        **meta: object,
    ) -> AbstractContextManager[None]:
        """Open one span, emitting ``START`` on entry and ``END``/``ERROR`` on exit.

        The OTEL span is made current for the whole body, so anything that
        opens a span inside — a Loom span, a third-party instrumentation, the
        host SDK — nests under it. Duration is measured with ``perf_counter``
        and attached to the closing event. If the body raises an ``Exception``,
        the failure is recorded on the span, ``ERROR`` is emitted, and the
        exception is re-raised.

        A span without receivers only activates *trace_id* and emits ``ERROR``;
        in a dropped trace, a non-recording span of that trace is also current.

        Precondition: the ``with`` block is entered and exited in the same
        context. Driving it by hand across ``asend`` boundaries of an async
        generator detaches a context token in a context that never attached
        it. Use :meth:`open_span` for that shape.

        Args:
            scope: Logical unit of work — one of the values in
                :class:`~loom.core.observability.event.Scope`.
            name: Operation name within the scope.
            trace_id: Trace identifier propagated to both events.
            correlation_id: Business lineage identifier propagated to both events.
            **meta: Domain-specific fields forwarded as top-level keys in ``event.meta``.

        Example::

            with runtime.span(Scope.NODE, "transform", trace_id=tid, flow="ingest"):
                result = transform(message)
        """
        if not self._is_observed(scope):
            current: AbstractContextManager[object] | None = None
            if not self._traces:
                current = nullcontext()
            elif (dropped := self._dropped_span(trace_id, root=False)) is not None:
                current = use_span(dropped)
            if current is not None:
                return self._unobserved_span(current, scope, name, trace_id, correlation_id, meta)
        return self._observed_span(scope, name, trace_id, correlation_id, meta)

    @contextmanager
    def _observed_span(
        self,
        scope: Scope,
        name: str,
        trace_id: str | None,
        correlation_id: str | None,
        meta: Mapping[str, object],
    ) -> Generator[None]:
        identity = SpanIdentity.build(
            scope, name, trace_id=trace_id, correlation_id=correlation_id, meta=meta
        )
        start_event = identity.start_event()
        started = perf_counter()
        try:
            with (
                active_trace_id(trace_id),
                self._tracer.start_as_current_span(
                    start_event.otel_span_name(),
                    attributes=start_event.otel_attributes(),
                    record_exception=False,
                    set_status_on_exception=False,
                ) as otel_span,
            ):
                self.emit(start_event)
                try:
                    yield
                except Exception as exc:
                    self._close_span(otel_span, identity.error_event(exc, elapsed_ms(started)))
                    raise
                else:
                    self._close_span(otel_span, identity.end_event(elapsed_ms(started)))
        finally:
            self._flush_root(scope)

    @contextmanager
    def _unobserved_span(
        self,
        current: AbstractContextManager[object],
        scope: Scope,
        name: str,
        trace_id: str | None,
        correlation_id: str | None,
        meta: Mapping[str, object],
    ) -> Generator[None]:
        started = perf_counter()
        try:
            with active_trace_id(trace_id), current:
                try:
                    yield
                except Exception as exc:
                    identity = SpanIdentity.build(
                        scope, name, trace_id=trace_id, correlation_id=correlation_id, meta=meta
                    )
                    self.emit(identity.error_event(exc, elapsed_ms(started)))
                    raise
        finally:
            self._flush_root(scope)

    def open_span(
        self,
        scope: Scope,
        name: str,
        *,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        links: Sequence[Link] | None = None,
        start_time_ns: int | None = None,
        root: bool = False,
        attributes: Mapping[str, object] | None = None,
        **meta: object,
    ) -> LoomSpan:
        """Open a span whose end does not share a lexical scope with its start.

        The returned handle is never made current, so it can be closed from a
        different context than the one that opened it — the shape a streaming
        response has, where the span opens on one ``asend`` and closes on
        another. Its parent is captured now, from the current context.

        Prefer :meth:`span` whenever the span opens and closes together.

        Without receivers, the handle does not record and emits only on failure.

        Args:
            scope: Logical unit of work — one of the values in
                :class:`~loom.core.observability.event.Scope`.
            name: Operation name within the scope.
            trace_id: Trace identifier propagated to every event of the span.
                When it is a 32-character hex id and the span turns out to be a
                root, it also becomes the OTEL trace id.
            correlation_id: Business lineage identifier propagated likewise.
            links: Spans this one fans in from — a batch operation has N
                parents, which a trace tree cannot express.
            start_time_ns: Epoch nanoseconds the work really started at, for a
                span opened after the fact.
            root: Open the span with no parent, whatever the ambient context
                is. A message's own span must land in the message's trace, not
                in the trace of the batch or node that happens to enclose it.
            attributes: Extra fields merged into ``**meta``, for keys that are
                not valid Python identifiers such as ``terminal.reason``.
            **meta: Domain-specific fields forwarded as top-level keys in ``event.meta``.

        Returns:
            The open span handle. The caller owns closing it exactly once with
            :meth:`~loom.core.observability.span.LoomSpan.end` or
            :meth:`~loom.core.observability.span.LoomSpan.fail`.

        Example::

            handle = runtime.open_span(Scope.AGENT, "agent_run", agent=name)
            with handle.end_on_exit():
                async for frame in frames:
                    yield frame
        """
        identity = SpanIdentity.build(
            scope,
            name,
            trace_id=trace_id,
            correlation_id=correlation_id,
            meta={**meta, **(attributes or {})},
        )
        if not self._is_observed(scope):
            if self._traces:
                stand_in = self._dropped_span(trace_id, root=root)
            else:
                context = Context() if root else None
                stand_in = self._tracer.start_span(scope.value, context=context)
            if stand_in is not None:
                return LoomSpan.unobserved(
                    span=stand_in,
                    identity=identity,
                    emit=self.emit,
                    on_closed=partial(self._flush_root, scope),
                )
        with active_trace_id(trace_id):
            return LoomSpan.open(
                tracer=self._tracer,
                identity=identity,
                emit=self.emit,
                on_closed=partial(self._flush_root, scope),
                links=links,
                start_time_ns=start_time_ns,
                root=root,
            )

    def _close_span(self, otel_span: Span, event: LifecycleEvent) -> None:
        """Stamp the outcome on the span and emit its closing event."""
        event.stamp_outcome(otel_span)
        self.emit(event)

    @classmethod
    def from_config(
        cls,
        config: ObservabilityConfig,
        *,
        environment: Environment | str | None = None,
        service_name: str | None = None,
        service_version: str | None = None,
        log_stream: TextIO | None = None,
    ) -> Self:
        """Build an ``Observability`` from an ``ObservabilityConfig``.

        Observers are instantiated in order: log → Prometheus. When no
        backend is enabled, a
        :class:`~loom.core.observability.observer.noop.NoopObserver` is used so
        the runtime is always safe to call.

        The tracer is resolved from the OTEL section: none when OTEL is off,
        Loom's own provider when an endpoint is configured, and the host's
        provider when the endpoint is empty.

        When ``log`` is enabled, the log format is installed from inside this
        method, so it is in place before any observer emits its first event.
        ``log.subject_key`` keys the caller of loom's security records whether
        or not ``log`` is enabled.

        Args:
            config: Unified observability configuration.
            environment: Environment of the process; picks the default log
                format and is written on every record. Resolved like
                :meth:`~loom.core.environment.Environment.resolve` when ``None``.
            service_name: ``app.name``, written on every log record and the OTEL Resource's
                ``service.name`` unless the OTEL configuration names one.
            service_version: ``app.version``, written on every log record.
            log_stream: Where loom's log handler writes; stdout when omitted.

        Returns:
            Configured ``Observability`` ready for use.

        Raises:
            ConfigError: If OTEL config is invalid (wrong protocol, missing exporter).
            ConfigError: If OTEL log export is enabled while the log backend is not.
            MissingExtraError: If Prometheus is enabled and its extra is unavailable.
        """
        if config.otel.exports_logs and not config.log.enabled:
            raise ConfigError(
                "observability.otel.export_logs requires observability.log.enabled=True."
            )
        if config.otel.exports_logs and config.otel.config is None:
            raise ConfigError(
                "observability.otel.export_logs requires observability.otel.config to be provided."
            )

        identity = LogIdentity(
            environment=Environment.resolve(environment),
            service_name=service_name,
            service_version=service_version,
        )
        if config.log.enabled:
            cls._install_logging(config, identity, log_stream)
        SubjectHasher(config.log.subject_key).install()
        return cls._built(config, identity)

    def serving(self, config: ObservabilityConfig) -> Self:
        """The observers and tracer *config* builds, writing records as this runtime does.

        The process keeps the logging and the subject hasher
        :meth:`from_config` installed; only what *config* builds for this
        runtime is built again, so nothing read under another configuration
        stays in it.

        Args:
            config: The ``observability`` section, decoded from the
                configuration the new runtime serves.
        """
        return self._built(config, self._log_identity)

    @classmethod
    def _built(cls, config: ObservabilityConfig, identity: LogIdentity) -> Self:
        """The observers, tracer and scrape settings of *config*; the process is left as it is."""
        otel_config = config.otel.config
        otel_service = cls._otel_service(otel_config, identity)
        observers: list[LifecycleObserver] = []
        if config.log.enabled:
            observers.append(LogLifecycleObserver())
        if config.prometheus.enabled:
            observers.append(
                prometheus_island().PrometheusLifecycleObserver(
                    pushgateway_url=config.prometheus.pushgateway_url
                )
            )
        ratio_drop: RatioDrop | None = None
        if config.otel.enabled and otel_config is not None:
            from loom.core.observability.observer.otel import OtelExport

            export = OtelExport(otel_config, service_name=otel_service)
            tracer, flusher = export.build_tracer()
            ratio_drop = export.ratio_drop()
        else:
            tracer, flusher = NoOpTracer(), None
        scrape_port = config.prometheus.scrape_port
        scrape_addr = config.prometheus.scrape_address
        return cls(
            observers or [NoopObserver()],
            tracer=tracer,
            _scrape_port=scrape_port,
            _scrape_addr=scrape_addr,
            _span_flusher=flusher,
            _max_span_links=(
                config.otel.config.max_span_links if config.otel.config is not None else 128
            ),
            _log_identity=identity,
            _ratio_drop=ratio_drop,
        )

    @staticmethod
    def _otel_service(otel_config: OtelConfig | None, identity: LogIdentity) -> str:
        """The OTEL ``service.name``: the OTEL configuration's, else ``app.name``."""
        if otel_config is None:
            return DEFAULT_SERVICE_NAME
        return otel_config.resolve_service_name(identity.service_name)

    @classmethod
    def _install_logging(
        cls, config: ObservabilityConfig, identity: LogIdentity, log_stream: TextIO | None
    ) -> None:
        """Install the log handler and any OTEL handler before observers can emit."""
        otel_config = config.otel.config
        otel_service = cls._otel_service(otel_config, identity)
        handlers: list[logging.Handler] = []
        if config.otel.exports_logs and otel_config is not None:
            from loom.core.observability.observer.otel import OtelExport

            handler = OtelExport(otel_config, service_name=otel_service).build_log_export(identity)
            handlers.append(handler)
        config.log.install(identity, extra_handlers=handlers, stream=log_stream)

    @classmethod
    def noop(cls) -> Self:
        """Build a no-op runtime for tests and environments without observability.

        Returns:
            ``Observability`` backed by a single ``NoopObserver`` and a
            no-op tracer — no observer call, no span, no ambient lookup.
        """
        return cls([NoopObserver()], tracer=NoOpTracer())


__all__ = ["Observability"]
