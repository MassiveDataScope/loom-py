"""Spans of the traces Loom's own ratio sampler drops."""

from __future__ import annotations

import random
from collections.abc import Callable

import pytest
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http import trace_exporter
from opentelemetry.sdk.trace import TracerProvider, export
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
from opentelemetry.trace import SpanContext

from loom.core.config.observability import OtelConfig
from loom.core.model.redaction import Dsn
from loom.core.observability.config import (
    LogObservabilityConfig,
    ObservabilityConfig,
    OtelObservabilityConfig,
)
from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from loom.core.observability.observability import Observability
from loom.core.observability.observer.otel import OtelExport
from loom.core.observability.otel_ids import LoomMessageIdGenerator
from loom.core.observability.protocol import LifecycleObserver
from loom.core.tracing.context import active_trace_id
from loom.testing import make

_KEPT = "0" * 31 + "1"
_DROPPED = "0" * 16 + "f" * 16
_RATIO_SAMPLERS = ["traceidratio", "parentbased_traceidratio"]


class _Deaf:
    """An observer that listens to no scope."""

    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)

    def listens_to(self, scope: Scope) -> bool:
        return False


class _Everything:
    """An observer that takes every event, as the Prometheus one does."""

    def __init__(self) -> None:
        self.kinds: list[EventKind] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.kinds.append(event.kind)


Runtime = Callable[..., tuple[Observability, _Deaf]]
Build = Callable[..., Observability]


@pytest.fixture
def exporter(monkeypatch: pytest.MonkeyPatch) -> InMemorySpanExporter:
    """The exporter of Loom's own provider, written to as each span ends."""
    memory = InMemorySpanExporter()
    monkeypatch.setattr(trace_exporter, "OTLPSpanExporter", lambda **_options: memory)
    monkeypatch.setattr(export, "BatchSpanProcessor", export.SimpleSpanProcessor)
    return memory


@pytest.fixture
def observed_by(exporter: InMemorySpanExporter) -> Build:
    """A runtime around one observer, tracing as its OTEL configuration says."""

    def build(
        observer: LifecycleObserver,
        sampler: str = "parentbased_traceidratio",
        ratio: float = 0.5,
        endpoint: str | None = "http://collector:4318/v1/traces",
    ) -> Observability:
        config = make(
            OtelConfig,
            endpoint=None if endpoint is None else Dsn(endpoint),
            sampler=sampler,
            sampler_ratio=ratio,
        )
        otel = OtelExport(config)
        tracer, flusher = otel.build_tracer()
        return Observability(
            [observer], tracer=tracer, _span_flusher=flusher, _ratio_drop=otel.ratio_drop()
        )

    return build


@pytest.fixture
def runtime(observed_by: Build) -> Runtime:
    """A runtime observed by a deaf observer only."""

    def build(
        sampler: str = "parentbased_traceidratio",
        ratio: float = 0.5,
        endpoint: str | None = "http://collector:4318/v1/traces",
    ) -> tuple[Observability, _Deaf]:
        deaf = _Deaf()
        return observed_by(deaf, sampler, ratio, endpoint), deaf

    return build


def _names(exporter: InMemorySpanExporter) -> list[str]:
    return [span.name for span in exporter.get_finished_spans()]


def _exported_traces(exporter: InMemorySpanExporter) -> set[int]:
    return {span.context.trace_id for span in exporter.get_finished_spans() if span.context}


@pytest.mark.parametrize("sampler", _RATIO_SAMPLERS)
class TestSampledOut:
    def _current(self) -> tuple[SpanContext, bool]:
        span = trace.get_current_span()
        return span.get_span_context(), span.is_recording()

    def _assert_unsampled_stand_in(self, context: SpanContext, recording: bool) -> None:
        assert context.is_valid
        assert context.trace_id == int(_DROPPED, 16)
        assert not context.trace_flags.sampled
        assert not context.is_remote
        assert not recording

    def test_a_kept_trace_exports_as_before(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, deaf = runtime(sampler)

        with observability.span(Scope.NODE, "step", trace_id=_KEPT):
            pass
        observability.open_span(Scope.NODE, "handle", trace_id=_KEPT, root=True).end()

        assert _names(exporter) == ["node:step", "node:handle"]
        assert _exported_traces(exporter) == {int(_KEPT, 16)}
        assert [event.kind for event in deaf.events] == [EventKind.START, EventKind.END] * 2

    def test_a_dropped_trace_exports_nothing_and_no_selective_observer_hears_it(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, deaf = runtime(sampler)

        with observability.span(Scope.NODE, "step", trace_id=_DROPPED):
            pass
        observability.open_span(Scope.NODE, "handle", trace_id=_DROPPED, root=True).end()
        with active_trace_id(_DROPPED), observability.span(Scope.NODE, "ambient"):
            pass

        assert _names(exporter) == []
        assert deaf.events == []

    def test_the_exported_traces_are_those_the_sdk_alone_exports(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        seeded = random.Random(7)
        ids = [format(seeded.getrandbits(128), "032x") for _ in range(400)]
        ratio = TraceIdRatioBased(0.1)
        alone = InMemorySpanExporter()
        provider = TracerProvider(
            id_generator=LoomMessageIdGenerator(),
            sampler=ratio if sampler == "traceidratio" else ParentBased(ratio),
        )
        provider.add_span_processor(export.SimpleSpanProcessor(alone))
        observability, _ = runtime(sampler, 0.1)

        for trace_id in ids:
            with active_trace_id(trace_id):
                provider.get_tracer("sdk").start_span("s").end()
            with observability.span(Scope.NODE, "step", trace_id=trace_id):
                pass

        assert _exported_traces(exporter) == _exported_traces(alone)
        assert 0 < len(_exported_traces(alone)) < len(ids)

    def test_a_child_of_a_recording_span_is_exported_whatever_its_own_trace_id(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, _ = runtime(sampler)

        with (
            observability.span(Scope.NODE, "parent", trace_id=_KEPT),
            observability.span(Scope.NODE, "child", trace_id=_DROPPED),
        ):
            observability.open_span(Scope.NODE, "handle", trace_id=_DROPPED).end()

        assert _names(exporter) == ["node:handle", "node:child", "node:parent"]
        assert _exported_traces(exporter) == {int(_KEPT, 16)}

    def test_the_body_of_a_dropped_span_runs_under_an_unsampled_span_of_its_trace(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, _ = runtime(sampler)

        with observability.span(Scope.NODE, "step", trace_id=_DROPPED):
            self._assert_unsampled_stand_in(*self._current())
            with observability.span(Scope.NODE, "child"):
                pass

        assert not self._current()[0].is_valid
        assert _names(exporter) == []

    def test_a_dropped_handle_carries_an_unsampled_context_of_its_trace(
        self, runtime: Runtime, sampler: str
    ) -> None:
        observability, _ = runtime(sampler)

        handle = observability.open_span(Scope.NODE, "handle", trace_id=_DROPPED, root=True)

        self._assert_unsampled_stand_in(handle.span_context, handle.is_recording())
        with handle.as_current():
            assert self._current()[0] == handle.span_context

    def test_a_failure_in_a_dropped_trace_reaches_the_observers_and_is_not_exported(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, deaf = runtime(sampler)

        with (
            pytest.raises(ValueError),
            observability.span(Scope.NODE, "step", trace_id=_DROPPED),
        ):
            raise ValueError
        observability.open_span(Scope.NODE, "handle", trace_id=_DROPPED).fail(ValueError())

        assert [(event.kind, event.name) for event in deaf.events] == [
            (EventKind.ERROR, "step"),
            (EventKind.ERROR, "handle"),
        ]
        assert _names(exporter) == []

    def test_an_observer_that_takes_everything_hears_a_dropped_trace(
        self, observed_by: Build, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        everything = _Everything()
        observability = observed_by(everything, sampler)

        with observability.span(Scope.NODE, "step", trace_id=_DROPPED):
            pass

        assert everything.kinds == [EventKind.START, EventKind.END]
        assert _names(exporter) == []

    def test_a_span_entered_inside_a_sampled_span_is_exported_wherever_it_was_built(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, _ = runtime(sampler)
        built_outside = observability.span(Scope.NODE, "child", trace_id=_DROPPED)

        with observability.span(Scope.NODE, "parent", trace_id=_KEPT), built_outside:
            pass

        assert _names(exporter) == ["node:child", "node:parent"]

    def test_a_decorated_function_runs_dropped_more_than_once(
        self, runtime: Runtime, exporter: InMemorySpanExporter, sampler: str
    ) -> None:
        observability, _ = runtime(sampler)

        @observability.span(Scope.NODE, "step", trace_id=_DROPPED)
        def work() -> None:
            self._assert_unsampled_stand_in(*self._current())

        work()
        work()

        assert _names(exporter) == []

    @pytest.mark.parametrize("trace_id", [None, "job-42", "0" * 32])
    def test_a_trace_id_the_sampler_never_sees_keeps_the_full_span(
        self, runtime: Runtime, sampler: str, trace_id: str | None
    ) -> None:
        observability, deaf = runtime(sampler)

        with observability.span(Scope.NODE, "step", trace_id=trace_id):
            pass

        assert [event.kind for event in deaf.events] == [EventKind.START, EventKind.END]


class TestFromConfig:
    def test_the_configured_ratio_sampler_reaches_the_runtime(
        self, exporter: InMemorySpanExporter
    ) -> None:
        otel = make(
            OtelConfig,
            endpoint=Dsn("http://collector:4318/v1/traces"),
            sampler="traceidratio",
            sampler_ratio=0.5,
        )

        built = Observability.from_config(
            ObservabilityConfig(
                log=LogObservabilityConfig(enabled=False),
                otel=OtelObservabilityConfig(enabled=True, config=otel),
            )
        )

        assert built._ratio_drop is not None
        assert built._ratio_drop == OtelExport(otel).ratio_drop()


class TestNoTracer:
    def test_a_failure_in_an_unobserved_span_leaves_the_hosts_span_as_it_was(
        self, exporter: InMemorySpanExporter
    ) -> None:
        provider = TracerProvider()
        provider.add_span_processor(export.SimpleSpanProcessor(exporter))
        host = provider.get_tracer("host")
        observability = Observability([_Deaf()])

        with host.start_as_current_span("host"):
            current = trace.get_current_span()
            with pytest.raises(ValueError), observability.span(Scope.NODE, "step"):
                assert trace.get_current_span() is current
                raise ValueError

        [span] = exporter.get_finished_spans()
        assert span.events == ()
        assert span.status.is_ok or span.status.is_unset


class TestNoShortcut:
    @pytest.mark.parametrize(
        ("sampler", "ratio"),
        [("always_off", 0.5), ("parentbased_always_off", 0.5), ("traceidratio", 1.0)],
    )
    def test_any_other_sampler_keeps_every_event(
        self, runtime: Runtime, sampler: str, ratio: float
    ) -> None:
        observability, deaf = runtime(sampler, ratio)

        with observability.span(Scope.NODE, "step", trace_id=_DROPPED):
            pass

        assert [event.kind for event in deaf.events] == [EventKind.START, EventKind.END]

    def test_the_host_provider_keeps_every_event(
        self, runtime: Runtime, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(trace, "_TRACER_PROVIDER", TracerProvider(), raising=False)
        observability, deaf = runtime(endpoint=None)

        with observability.span(Scope.NODE, "step", trace_id=_DROPPED):
            pass

        assert [event.kind for event in deaf.events] == [EventKind.START, EventKind.END]
