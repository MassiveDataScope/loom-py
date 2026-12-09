"""Frozen payload that every Notifier receives."""

from __future__ import annotations

import os
from typing import Any

from loom.core.config.errors import ConfigError
from loom.core.environment import resolve_environment
from loom.core.log_names import LogField
from loom.core.model import LoomFrozenStruct
from loom.prefect._meta import FlowIdentity
from loom.prefect._summary import get_run_summary
from loom.prefect.event import PrefectKey


class NotifyEvent(LoomFrozenStruct, frozen=True, kw_only=True):
    """Lifecycle snapshot sent to notifiers on terminal flow states.

    Args:
        flow_name: Prefect flow name.
        flow_run_name: Computed run name (e.g. correlation_id + HHMMSS).
        flow_run_url: Direct link to the flow run in the Prefect UI.
        state: Terminal Prefect state name (``"Completed"``, ``"Failed"``,
            ``"Crashed"``).
        correlation_id: Business correlation id of the run. Empty string
            when not applicable (e.g. maintenance flows).
        duration_seconds: Wall-clock time from flow start to terminal state,
            as reported by Prefect. ``None`` when unavailable.
        env: Environment the run ran in, the process one (e.g.
            ``"production"``, ``"staging"``); the hooks always fill it.
        message: Loom's one-line summary of the run, when the flow body
            wrote one; never the text of the failure.
        deployment: Deployment name when several deployments group under
            the flow, so the notification says which one ran; ``None`` for a
            deployment named after its flow.
        label: Name the notification is headed with, as the hooks fill it
            from :attr:`~loom.prefect._meta.FlowIdentity.label`: the flow
            name, or ``<flow>/<deployment>``. ``None`` heads it with
            ``flow_name``.
    """

    flow_name: str
    flow_run_name: str
    flow_run_url: str
    state: str
    correlation_id: str
    duration_seconds: float | None = None
    env: str | None = None
    message: str | None = None
    deployment: str | None = None
    label: str | None = None

    @classmethod
    def from_run(cls, identity: FlowIdentity, flow_run: Any, state_name: str) -> NotifyEvent:
        """Capture a Prefect run and its Loom summary for a terminal state."""
        return cls(
            flow_name=identity.flow,
            deployment=None if identity.shares_name else identity.deployment,
            label=identity.label,
            flow_run_name=getattr(flow_run, "name", "") or "",
            flow_run_url=_run_url(flow_run),
            state=state_name,
            correlation_id=_correlation_from_params(flow_run),
            duration_seconds=_duration_from_run(flow_run),
            env=_env_from_params(flow_run),
            message=get_run_summary(),
        )

    @property
    def title(self) -> str:
        """Heading for the notification, defaulting to its flow name."""
        return self.label or self.flow_name

    def run_details(self) -> list[tuple[str, str]]:
        """Return the labelled run details of this run, omitting absent ones."""
        details = [("run", self.flow_run_name)]
        if self.env:
            details.append(("env", self.env))
        if self.correlation_id:
            details.append(("correlation", self.correlation_id))
        if self.duration_seconds is not None:
            details.append(("duration", self._format_duration(self.duration_seconds)))
        return details

    @staticmethod
    def _format_duration(seconds: float) -> str:
        s = int(seconds)
        if s < 60:
            return f"{s}s"
        m, s = divmod(s, 60)
        if m < 60:
            return f"{m}m {s:02d}s"
        h, m = divmod(m, 60)
        return f"{h}h {m:02d}m {s:02d}s"

    def log_fields(self) -> dict[str, str]:
        """The fields a record about this notification carries: flow, state and correlation id."""
        fields: dict[str, str] = {PrefectKey.FLOW: self.flow_name, LogField.STATUS: self.state}
        if self.correlation_id:
            fields[LogField.CORRELATION_ID] = self.correlation_id
        return fields


def _run_url(flow_run: Any) -> str:
    base = os.environ.get("PREFECT_UI_URL") or os.environ.get("PREFECT_API_URL", "")
    base = base.rstrip("/").removesuffix("/api")
    run_id = getattr(flow_run, "id", None)
    return f"{base}/flow-runs/flow-run/{run_id}" if base and run_id else ""


def _correlation_from_params(flow_run: Any) -> str:
    params = getattr(flow_run, "parameters", None) or {}
    return str(params.get("correlation_id") or "")


def _env_from_params(flow_run: Any) -> str:
    """Name the environment the run ran in: the process one.

    The run's ``env`` parameter only confirms it. When the process selector
    is itself invalid, the run failed on it, and the notification reports the
    parameter as given instead of failing a second time.
    """
    try:
        return str(resolve_environment())
    except ConfigError:
        params = getattr(flow_run, "parameters", None) or {}
        return str(params.get("env"))


def _duration_from_run(flow_run: Any) -> float | None:
    """Extract wall-clock duration from Prefect's flow_run object.

    Prefect exposes ``total_run_time`` as a ``datetime.timedelta`` on the
    flow run object passed to ``on_failure`` / ``on_completion`` hooks.
    Returns ``None`` when the attribute is absent or zero (run was so fast
    Prefect hadn't recorded it yet).
    """
    t = getattr(flow_run, "total_run_time", None)
    if t is None:
        return None
    seconds = t.total_seconds()
    return seconds if seconds > 0 else None


__all__ = ["NotifyEvent"]
