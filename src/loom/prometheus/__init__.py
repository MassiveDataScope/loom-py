"""Prometheus observability for Loom.

Optional module — requires ``prometheus-client``::

    pip install "loom-py[prometheus]"

Provides:

- :class:`PrometheusExecutionObserver` — wires into the bootstrap pipeline to
  record use-case level metrics (request counts, durations, errors).
- :class:`PrometheusMiddleware` — pure ASGI middleware that records
  HTTP-level metrics (request counts, durations by path template).

Example — :func:`~loom.composition.create_app` wires both, and serves the
scrape path, when ``observability.prometheus.enabled`` is set::

    # config/app.yaml
    #   observability:
    #     prometheus:
    #       enabled: true
    from loom.composition import create_app

    app = create_app("config/app.yaml")
"""

from __future__ import annotations

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    generate_latest,
    start_http_server,
)

from loom.prometheus.db_pool import PrometheusPoolMetrics
from loom.prometheus.execution_observer import PrometheusExecutionObserver
from loom.prometheus.kafka import KafkaMetricName, KafkaPrometheusMetrics
from loom.prometheus.lifecycle import PrometheusLifecycleObserver
from loom.prometheus.middleware import PrometheusMiddleware


def scrape_response(registry: CollectorRegistry | None) -> tuple[bytes, str]:
    """Return the scrape body and content type, using the default registry when omitted."""
    return generate_latest(registry or REGISTRY), CONTENT_TYPE_LATEST


__all__ = [
    "KafkaMetricName",
    "KafkaPrometheusMetrics",
    "PrometheusLifecycleObserver",
    "PrometheusExecutionObserver",
    "PrometheusMiddleware",
    "PrometheusPoolMetrics",
    "scrape_response",
    "start_http_server",
]
