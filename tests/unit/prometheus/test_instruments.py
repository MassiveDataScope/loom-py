"""Unit tests for Prometheus instrument construction and caching."""

from __future__ import annotations

import gc
import re
import weakref

import pytest
from prometheus_client import REGISTRY, CollectorRegistry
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
from loom.prometheus._instruments import cached_instruments, counter_spec, histogram_spec
from tests.helpers.asgi import AsgiRecorder, RecordingApp, http_scope
from tests.unit.prometheus.doubles import InstrumentContract


class TestMetricContract:
    def test_use_case_adapter_declares_its_instruments(
        self, instrument_contract: InstrumentContract
    ) -> None:
        registry = CollectorRegistry()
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
        self, instrument_contract: InstrumentContract
    ) -> None:
        registry = CollectorRegistry()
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
        self, instrument_contract: InstrumentContract
    ) -> None:
        registry = CollectorRegistry()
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
        self, instrument_contract: InstrumentContract
    ) -> None:
        registry = CollectorRegistry()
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
    def test_two_use_case_adapters_share_default_instruments(self) -> None:
        use_case = "UseCaseCacheProbe"
        for adapter in (PrometheusExecutionObserver(), PrometheusExecutionObserver()):
            adapter.on_event(
                ExecutionEvent(
                    kind=UseCaseEventKind.EXEC_DONE,
                    use_case_name=use_case,
                    status="success",
                )
            )
        assert REGISTRY.get_sample_value(
            "loom_usecase_requests_total",
            {"usecase": use_case, "status": "success"},
        ) == pytest.approx(2.0)

    def test_the_default_registry_passed_explicitly_shares_its_instruments(self) -> None:
        use_case = "UseCaseAliasedRegistryProbe"
        for adapter in (
            PrometheusExecutionObserver(),
            PrometheusExecutionObserver(registry=REGISTRY),
        ):
            adapter.on_event(
                ExecutionEvent(
                    kind=UseCaseEventKind.EXEC_DONE,
                    use_case_name=use_case,
                    status="success",
                )
            )
        assert REGISTRY.get_sample_value(
            "loom_usecase_requests_total",
            {"usecase": use_case, "status": "success"},
        ) == pytest.approx(2.0)

    def test_two_lifecycle_adapters_share_default_instruments(self) -> None:
        span = "LifecycleCacheProbe"
        for adapter in (PrometheusLifecycleObserver(), PrometheusLifecycleObserver()):
            adapter.on_event(LifecycleEvent(scope=Scope.USE_CASE, name=span, kind=EventKind.ERROR))
        assert REGISTRY.get_sample_value(
            "lifecycle_errors_total",
            {"scope": "use_case", "name": span},
        ) == pytest.approx(2.0)

    def test_two_kafka_recorders_share_default_instruments(self) -> None:
        topic = "kafka-cache-probe"
        for metrics in (KafkaPrometheusMetrics(), KafkaPrometheusMetrics()):
            metrics.on_event(
                LifecycleEvent(
                    scope=Scope.TRANSPORT,
                    name="kafka_produce",
                    kind=EventKind.END,
                    meta={"topic": topic},
                )
            )
        assert REGISTRY.get_sample_value(
            "streaming_kafka_produced_total",
            {"topic": topic, "status": "success"},
        ) == pytest.approx(2.0)

    def test_custom_registries_get_independent_instruments(self) -> None:
        first_registry = CollectorRegistry()
        second_registry = CollectorRegistry()
        labels = {"topic": "kafka-isolation-probe", "status": "success"}
        event = LifecycleEvent(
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
    def test_two_kafka_recorders_share_instruments_on_one_custom_registry(self) -> None:
        registry = CollectorRegistry()
        labels = {"topic": "kafka-custom-cache-probe", "status": "success"}
        event = LifecycleEvent(
            scope=Scope.TRANSPORT,
            name="kafka_produce",
            kind=EventKind.END,
            meta={"topic": labels["topic"]},
        )

        for metrics in (
            KafkaPrometheusMetrics(registry=registry),
            KafkaPrometheusMetrics(registry=registry),
        ):
            metrics.on_event(event)

        assert registry.get_sample_value("streaming_kafka_produced_total", labels) == pytest.approx(
            2.0
        )

    def test_specs_sharing_a_name_resolve_to_one_instrument(self) -> None:
        registry = CollectorRegistry()
        first = counter_spec("loom_shared_name_probe", "First documentation.", "label")
        second = counter_spec("loom_shared_name_probe", "Second documentation.", "label")

        assert (
            cached_instruments(registry, (first,))[first]
            is cached_instruments(registry, (second,))[second]
        )

    def test_a_name_reused_for_another_kind_is_rejected(self) -> None:
        registry = CollectorRegistry()
        counter = counter_spec("loom_kind_clash_probe", "Probe.")
        histogram = histogram_spec("loom_kind_clash_probe", "Probe.")
        cached_instruments(registry, (counter,))
        message = (
            "Metric 'loom_kind_clash_probe' is already registered as Counter with labels (), "
            "cannot build it as histogram with labels ()."
        )

        with pytest.raises(InvalidValue, match=re.escape(message)):
            cached_instruments(registry, (histogram,))

    @pytest.mark.parametrize(
        ("first_labels", "second_labels"),
        [(("topic",), ("status",)), (("topic", "status"), ("status", "topic"))],
    )
    def test_a_name_reused_with_other_labels_is_rejected(
        self, first_labels: tuple[str, ...], second_labels: tuple[str, ...]
    ) -> None:
        registry = CollectorRegistry()
        first = counter_spec("loom_label_clash_probe", "Probe.", *first_labels)
        second = counter_spec("loom_label_clash_probe", "Probe.", *second_labels)
        cached_instruments(registry, (first,))
        message = (
            f"Metric 'loom_label_clash_probe' is already registered as Counter with labels "
            f"{first_labels}, cannot build it as counter with labels {second_labels}."
        )

        with pytest.raises(InvalidValue, match=re.escape(message)):
            cached_instruments(registry, (second,))

    def test_a_collected_registry_releases_its_cached_instruments(self) -> None:
        registry = CollectorRegistry()
        cached_instruments(registry, (counter_spec("loom_collected_registry_probe", "Probe."),))
        registry_ref = weakref.ref(registry)

        del registry
        gc.collect()

        assert registry_ref() is None
