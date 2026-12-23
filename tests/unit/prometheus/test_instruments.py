"""Unit tests for Prometheus instrument construction and caching."""

from __future__ import annotations

import gc
import weakref
from collections.abc import Callable

import pytest
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram
from starlette.routing import Route

from loom.core.engine.events import EventKind as UseCaseEventKind
from loom.core.engine.events import ExecutionEvent
from loom.core.errors import InvalidValue
from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from loom.prometheus import (
    KafkaPrometheusMetrics,
    PrometheusExecutionObserver,
    PrometheusLifecycleObserver,
    PrometheusMiddleware,
)
from loom.prometheus._instruments import (
    InstrumentSpec,
    counter_spec,
    histogram_spec,
    instrument_cache,
)
from loom.testing import make
from tests.helpers.asgi import AsgiRecorder, RecordingApp, http_scope
from tests.unit.prometheus.doubles import InstrumentContract


class TestMetricContract:
    def test_use_case_adapter_declares_its_instruments(
        self, registry: CollectorRegistry, instrument_contract: InstrumentContract
    ) -> None:
        PrometheusExecutionObserver(registry=registry)
        assert instrument_contract(registry) == {
            (
                "loom_usecase_requests",
                "Total number of use-case executions by outcome.",
                "counter",
                ("usecase", "status"),
            ),
            (
                "loom_usecase_duration_seconds",
                "Use-case execution wall-clock time in seconds.",
                "histogram",
                ("usecase",),
            ),
            (
                "loom_usecase_errors",
                "Total number of use-case execution errors by error kind.",
                "counter",
                ("usecase", "error_kind"),
            ),
            (
                "loom_job_events",
                "Total number of job events by kind, job and abandonment reason.",
                "counter",
                ("kind", "job", "reason"),
            ),
        }

    def test_lifecycle_adapter_declares_its_instruments(
        self, registry: CollectorRegistry, instrument_contract: InstrumentContract
    ) -> None:
        PrometheusLifecycleObserver(registry=registry)
        assert instrument_contract(registry) == {
            (
                "lifecycle_duration_seconds",
                "Lifecycle span wall-clock duration in seconds.",
                "histogram",
                ("scope", "name"),
            ),
            (
                "lifecycle_errors",
                "Total lifecycle span errors by scope and name.",
                "counter",
                ("scope", "name"),
            ),
        }

    def test_kafka_recorder_declares_its_instruments(
        self, registry: CollectorRegistry, instrument_contract: InstrumentContract
    ) -> None:
        KafkaPrometheusMetrics(registry=registry)
        assert instrument_contract(registry) == {
            (
                "streaming_kafka_produced",
                "Total Kafka records produced.",
                "counter",
                ("topic", "status"),
            ),
            (
                "streaming_kafka_consumed",
                "Total Kafka records consumed.",
                "counter",
                ("topic", "status"),
            ),
            (
                "streaming_kafka_encode_duration_seconds",
                "Kafka envelope encode duration in seconds.",
                "histogram",
                ("content_type",),
            ),
            (
                "streaming_kafka_decode_duration_seconds",
                "Kafka envelope decode duration in seconds.",
                "histogram",
                ("content_type",),
            ),
        }

    def test_http_middleware_declares_its_instruments(
        self, registry: CollectorRegistry, instrument_contract: InstrumentContract
    ) -> None:
        PrometheusMiddleware(RecordingApp(), registry=registry)
        assert instrument_contract(registry) == {
            (
                "http_requests",
                "Total HTTP requests by method, path template, and status code.",
                "counter",
                ("method", "path_template", "status_code"),
            ),
            (
                "http_request_duration_seconds",
                "HTTP request duration in seconds by method and path template.",
                "histogram",
                ("method", "path_template"),
            ),
        }


class TestDefaultRegistryCache:
    @pytest.mark.parametrize(
        ("registry_kwargs", "use_case"),
        [({}, "UseCaseCacheProbe"), ({"registry": REGISTRY}, "UseCaseAliasedRegistryProbe")],
        ids=["implicit-default", "explicit-default"],
    )
    def test_two_use_case_adapters_share_default_instruments(
        self, registry_kwargs: dict[str, CollectorRegistry], use_case: str
    ) -> None:
        event = make(
            ExecutionEvent,
            kind=UseCaseEventKind.EXEC_DONE,
            use_case_name=use_case,
            status="success",
        )
        PrometheusExecutionObserver().on_event(event)
        PrometheusExecutionObserver(**registry_kwargs).on_event(event)
        assert REGISTRY.get_sample_value(
            "loom_usecase_requests_total",
            {"usecase": use_case, "status": "success"},
        ) == pytest.approx(2.0)

    def test_two_lifecycle_adapters_share_default_instruments(self) -> None:
        span = "LifecycleCacheProbe"
        event = make(LifecycleEvent, scope=Scope.USE_CASE, name=span, kind=EventKind.ERROR)
        PrometheusLifecycleObserver().on_event(event)
        PrometheusLifecycleObserver().on_event(event)
        assert REGISTRY.get_sample_value(
            "lifecycle_errors_total",
            {"scope": "use_case", "name": span},
        ) == pytest.approx(2.0)

    def test_two_kafka_recorders_share_default_instruments(self) -> None:
        topic = "kafka-cache-probe"
        event = make(
            LifecycleEvent,
            scope=Scope.TRANSPORT,
            name="kafka_produce",
            kind=EventKind.END,
            meta={"topic": topic},
        )
        KafkaPrometheusMetrics().on_event(event)
        KafkaPrometheusMetrics().on_event(event)
        assert REGISTRY.get_sample_value(
            "streaming_kafka_produced_total",
            {"topic": topic, "status": "success"},
        ) == pytest.approx(2.0)

    def test_custom_registries_get_independent_instruments(self) -> None:
        first_registry = CollectorRegistry()
        second_registry = CollectorRegistry()
        labels = {"topic": "kafka-isolation-probe", "status": "success"}
        event = make(
            LifecycleEvent,
            scope=Scope.TRANSPORT,
            name="kafka_produce",
            kind=EventKind.END,
            meta={"topic": labels["topic"]},
        )

        KafkaPrometheusMetrics(registry=first_registry).on_event(event)
        KafkaPrometheusMetrics(registry=second_registry)

        assert first_registry.get_sample_value(
            "streaming_kafka_produced_total", labels
        ) == pytest.approx(1.0)
        assert second_registry.get_sample_value("streaming_kafka_produced_total", labels) is None

    @pytest.mark.asyncio
    async def test_two_http_middlewares_share_default_instruments(self) -> None:
        path_template = "/http-cache-probe"
        scope = http_scope(path=path_template, route=Route(path_template, RecordingApp()))
        for middleware in (
            PrometheusMiddleware(RecordingApp()),
            PrometheusMiddleware(RecordingApp()),
        ):
            await AsgiRecorder().call(middleware, scope)
        assert REGISTRY.get_sample_value(
            "http_requests_total",
            {"method": "GET", "path_template": path_template, "status_code": "200"},
        ) == pytest.approx(2.0)


class TestCustomRegistryCache:
    def test_two_kafka_recorders_share_instruments_on_one_custom_registry(
        self, registry: CollectorRegistry
    ) -> None:
        labels = {"topic": "kafka-custom-cache-probe", "status": "success"}
        event = make(
            LifecycleEvent,
            scope=Scope.TRANSPORT,
            name="kafka_produce",
            kind=EventKind.END,
            meta={"topic": labels["topic"]},
        )

        KafkaPrometheusMetrics(registry=registry).on_event(event)
        KafkaPrometheusMetrics(registry=registry).on_event(event)

        assert registry.get_sample_value("streaming_kafka_produced_total", labels) == pytest.approx(
            2.0
        )

    def test_specs_sharing_a_name_resolve_to_one_instrument(
        self, registry: CollectorRegistry
    ) -> None:
        first = counter_spec("loom_shared_name_probe", "First documentation.", "label")
        second = counter_spec("loom_shared_name_probe", "Second documentation.", "label")

        assert (
            instrument_cache.for_registry(registry, (first,))[first]
            is instrument_cache.for_registry(registry, (second,))[second]
        )

    @pytest.mark.parametrize(
        ("first_labels", "second_spec", "second_labels", "diagnostic"),
        [
            ((), histogram_spec, (), "(), cannot build it as histogram with labels ()."),
            (
                ("topic",),
                counter_spec,
                ("status",),
                "('topic',), cannot build it as counter with labels ('status',).",
            ),
            (
                ("topic", "status"),
                counter_spec,
                ("status", "topic"),
                "('topic', 'status'), cannot build it as counter with labels ('status', 'topic').",
            ),
        ],
        ids=["different-kind", "different-labels", "reordered-labels"],
    )
    def test_a_name_reused_with_an_incompatible_spec_is_rejected(
        self,
        registry: CollectorRegistry,
        first_labels: tuple[str, ...],
        second_spec: Callable[..., InstrumentSpec[Counter] | InstrumentSpec[Histogram]],
        second_labels: tuple[str, ...],
        diagnostic: str,
    ) -> None:
        first = counter_spec("loom_clash_probe", "Probe.", *first_labels)
        second = second_spec("loom_clash_probe", "Probe.", *second_labels)
        instrument_cache.for_registry(registry, (first,))

        with pytest.raises(InvalidValue) as error:
            instrument_cache.for_registry(registry, (second,))
        assert str(error.value) == (
            "Metric 'loom_clash_probe' is already registered as Counter with labels " + diagnostic
        )

    def test_a_collected_registry_releases_its_cached_instruments(self) -> None:
        registry = CollectorRegistry()
        spec = counter_spec("loom_collected_registry_probe", "Probe.")
        instrument_cache.for_registry(registry, (spec,))
        registry_ref = weakref.ref(registry)

        del registry
        gc.collect()

        assert registry_ref() is None
