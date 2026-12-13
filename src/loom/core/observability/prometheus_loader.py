"""Load the Prometheus island through a typed interface without importing its SDK eagerly."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, cast

from loom.core.plugins.optional import import_optional

if TYPE_CHECKING:
    from prometheus_client import CollectorRegistry

    from loom.prometheus import db_pool, execution_observer, lifecycle, middleware


class PrometheusIsland(Protocol):
    """The observer, middleware, and scrape operations published by the island."""

    PrometheusExecutionObserver: type[execution_observer.PrometheusExecutionObserver]
    PrometheusLifecycleObserver: type[lifecycle.PrometheusLifecycleObserver]
    PrometheusMiddleware: type[middleware.PrometheusMiddleware]
    PrometheusPoolMetrics: type[db_pool.PrometheusPoolMetrics]

    def start_http_server(self, port: int, *, addr: str) -> object: ...

    def scrape_response(self, registry: CollectorRegistry | None) -> tuple[bytes, str]: ...


def prometheus_island() -> PrometheusIsland:
    """Load the Prometheus island.

    Raises:
        MissingExtraError: When the Prometheus extra is unavailable.
    """
    return cast(PrometheusIsland, import_optional("loom.prometheus", extra="prometheus"))


__all__ = ["PrometheusIsland", "prometheus_island"]
