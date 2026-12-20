"""The observers of the runs a flow body starts."""

from __future__ import annotations

import os
import uuid

from loom.core.observability.protocol import LifecycleObserver
from loom.etl.deployment import RunProgressObserver
from loom.prefect.observer import PrefectTaskRunObserver


def build_observers(
    flow_run_id: uuid.UUID | None,
    progress: RunProgressObserver,
) -> list[LifecycleObserver]:
    """Assemble the lifecycle observers for one runner invocation."""
    observers: list[LifecycleObserver] = []
    if flow_run_id is not None:
        observers.append(PrefectTaskRunObserver(flow_run_id=flow_run_id))
    observers.append(progress)
    prometheus = _maybe_build_prometheus_adapter()
    if prometheus is not None:
        observers.append(prometheus)
    return observers


def _maybe_build_prometheus_adapter() -> LifecycleObserver | None:
    pushgateway = os.environ.get("PROMETHEUS_PUSHGATEWAY_URL")
    if not pushgateway:
        return None
    try:
        from loom.prometheus.lifecycle import PrometheusLifecycleObserver  # noqa: PLC0415
    except ImportError:
        return None
    return PrometheusLifecycleObserver(pushgateway_url=pushgateway)


__all__ = ["build_observers"]
