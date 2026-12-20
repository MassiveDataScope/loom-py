"""Record on a flow run the parameter values it runs with."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any
from uuid import UUID

import msgspec
from prefect import get_client
from prefect.context import FlowRunContext
from prefect.settings import PREFECT_CLIENT_MAX_RETRIES, temporary_settings

from loom.etl.deployment._placeholders import is_placeholder
from loom.prefect.event import PrefectEvent, PrefectKey

_log = logging.getLogger(__name__)

_RECORD_TIMEOUT_SECONDS = 10.0


def record_run_params(values: Mapping[str, Any]) -> None:
    """Replace the placeholders stored on the current flow run with their values.

    The run then shows, and a resubmitted or copied run reuses, the window it
    processed. The payload is the run's stored parameters with each stored
    placeholder that has an entry in *values* replaced by it, as JSON (ISO 8601
    for dates); nothing else is added or changed. Nothing is sent when the run
    stores no placeholder or outside a flow run. The call gets one short
    attempt; a failure is logged and does not fail the run.

    Args:
        values: Resolved value of each parameter, by name.
    """
    run = _stored_run()
    if run is None:
        return
    flow_run_id, stored = run
    try:
        _update_stored_params(flow_run_id, stored, values)
    except Exception:
        _log.exception(
            PrefectEvent.PARAMETERS_RECORD_FAILED, extra={PrefectKey.RUN: str(flow_run_id)}
        )


def _update_stored_params(
    flow_run_id: UUID, stored: dict[str, Any], values: Mapping[str, Any]
) -> None:
    concrete = msgspec.to_builtins(values)
    changed = {
        key: concrete[key]
        for key, value in stored.items()
        if is_placeholder(value) and key in concrete
    }
    if not changed:
        return
    with (
        temporary_settings(updates={PREFECT_CLIENT_MAX_RETRIES: 0}),
        get_client(sync_client=True, httpx_settings={"timeout": _RECORD_TIMEOUT_SECONDS}) as client,
    ):
        client.update_flow_run(flow_run_id, parameters={**stored, **changed})


def _stored_run() -> tuple[UUID, dict[str, Any]] | None:
    ctx = FlowRunContext.get()
    if ctx is None or ctx.flow_run is None:
        return None
    return ctx.flow_run.id, dict(ctx.flow_run.parameters)


__all__ = ["record_run_params"]
