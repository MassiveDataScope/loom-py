"""Run-time helpers shared by flow bodies: run progress and observers."""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime

from loom.core.observability.protocol import LifecycleObserver
from loom.etl.deployment import RunProgress, RunProgressObserver, RunProgressStore
from loom.prefect.observer import PrefectTaskRunObserver


def load_or_init_progress(store: RunProgressStore | None, run_key: str) -> RunProgress:
    """Load the progress of *run_key*, or start an empty one."""
    loaded = store.load(run_key) if store is not None else None
    if loaded is not None:
        return loaded
    return RunProgress(
        run_key=run_key,
        steps=(),
        updated_at=datetime.now(tz=UTC),
    )


def maybe_delete_progress(store: RunProgressStore | None, run_key: str) -> None:
    """Delete the progress of *run_key* when a store is configured."""
    if store is None:
        return
    store.delete(run_key)


def build_observers(
    flow_run_id: uuid.UUID | None,
    progress_store: RunProgressStore | None,
    progress: RunProgress | None,
) -> list[LifecycleObserver]:
    """Assemble the lifecycle observers for one runner invocation."""
    observers: list[LifecycleObserver] = []
    if flow_run_id is not None:
        observers.append(PrefectTaskRunObserver(flow_run_id=flow_run_id))
    if progress_store is not None and progress is not None:
        observers.append(RunProgressObserver(progress_store, progress))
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


__all__ = ["build_observers", "load_or_init_progress", "maybe_delete_progress"]
