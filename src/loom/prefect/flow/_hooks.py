"""Prefect lifecycle hooks attached to loom ETL flows."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Any

from loom.prefect._async import run_sync
from loom.prefect._meta import FlowIdentity
from loom.prefect.event import PrefectEvent, PrefectKey
from loom.prefect.notify import Notifier, NotifyEvent

_log = logging.getLogger(__name__)


def pause_schedule_on_failure(flow: Any, flow_run: Any, state: Any) -> None:  # noqa: ARG001
    """Deactivate the deployment's schedules on terminal failure."""
    deployment_id = getattr(flow_run, "deployment_id", None)
    if not deployment_id:
        return

    fields: dict[str, object] = {PrefectKey.DEPLOYMENT: str(deployment_id)}
    try:
        from prefect.client.orchestration import get_client  # noqa: PLC0415

        async def _pause() -> None:
            async with get_client() as client:
                deployment = await client.read_deployment(deployment_id)
                for sched in deployment.schedules or []:
                    await client.update_deployment_schedule(deployment_id, sched.id, active=False)

        run_sync(_pause())
        _log.warning(PrefectEvent.SCHEDULES_PAUSED, extra=fields)
    except Exception:  # noqa: BLE001
        _log.warning(PrefectEvent.SCHEDULES_PAUSE_FAILED, extra=fields, exc_info=True)


def make_notification_hooks(
    identity: FlowIdentity,
    notifiers: Iterable[Notifier],
) -> tuple[list[Any], list[Any], list[Any]]:
    """Return Prefect ``on_failure`` / ``on_completion`` / ``on_crashed`` hook lists.

    Prefect 3 runs ``on_crashed``, not ``on_failure``, for a crashed run;
    each notifier applies its own state filter. Hooks run inside the
    flow process, so a crash that kills it (OOM, an ECS ``SIGKILL``) or
    happens before the flow loads notifies nothing; that needs a Prefect
    server automation on ``prefect.flow-run.Crashed``.
    """
    notifiers_tuple = tuple(notifiers)
    if not notifiers_tuple:
        return [], [], []

    def _dispatch(state_name: str) -> Any:
        def _hook(flow: Any, flow_run: Any, state: Any) -> None:  # noqa: ARG001
            event = NotifyEvent.from_run(identity, flow_run, state_name)
            for n in notifiers_tuple:
                try:
                    n.notify(event)
                except Exception:  # noqa: BLE001
                    _log.warning(
                        PrefectEvent.NOTIFICATION_FAILED, extra=event.log_fields(), exc_info=True
                    )

        return _hook

    return [_dispatch("Failed")], [_dispatch("Completed")], [_dispatch("Crashed")]


__all__ = ["make_notification_hooks", "pause_schedule_on_failure"]
