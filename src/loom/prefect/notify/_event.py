"""Frozen payload that every Notifier receives."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.core.log_names import LogField
from loom.core.model import LoomFrozenStruct
from loom.etl.event import EtlKey
from loom.prefect._meta import FlowIdentity
from loom.prefect._summary import get_run_summary
from loom.prefect.event import PrefectKey


class NotifyEvent(LoomFrozenStruct, frozen=True, kw_only=True):
    """Lifecycle snapshot sent to notifiers on terminal flow states.

    Args:
        flow_name: Prefect flow name.
        flow_run_name: Computed run name (e.g. the run key and HHMMSS).
        flow_run_url: Direct link to the flow run in the Prefect UI.
        state: Terminal Prefect state name (``"Completed"``, ``"Failed"``,
            ``"Crashed"``).
        run_key: The ``run_key`` parameter of the run; empty when the launch
            gave none.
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
    run_key: str
    duration_seconds: float | None = None
    env: str | None = None
    message: str | None = None
    deployment: str | None = None
    label: str | None = None

    @classmethod
    def from_run(cls, identity: FlowIdentity, flow_run: Any, state_name: str) -> NotifyEvent:
        """Capture a Prefect run and its Loom summary for a terminal state."""
        run = _FinishedRun(flow_run)
        return cls(
            flow_name=identity.flow,
            deployment=None if identity.shares_name else identity.deployment,
            label=identity.label,
            flow_run_name=run.name,
            flow_run_url=run.url,
            state=state_name,
            run_key=run.run_key,
            duration_seconds=run.duration_seconds,
            env=run.environment,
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
        if self.run_key:
            details.append(("run key", self.run_key))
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
        """The fields a record about this notification carries: flow, state and run key."""
        fields: dict[str, str] = {PrefectKey.FLOW: self.flow_name, LogField.STATUS: self.state}
        if self.run_key:
            fields[EtlKey.RUN_KEY] = self.run_key
        return fields


@dataclass(frozen=True, slots=True)
class _FinishedRun:
    """Reads what a notification says from the run Prefect passes to its hooks."""

    flow_run: Any

    @property
    def name(self) -> str:
        return getattr(self.flow_run, "name", "") or ""

    @property
    def url(self) -> str:
        """Link to the run in the Prefect UI, or empty when its address is not known."""
        base = os.environ.get("PREFECT_UI_URL") or os.environ.get("PREFECT_API_URL", "")
        base = base.rstrip("/").removesuffix("/api")
        run_id = getattr(self.flow_run, "id", None)
        return f"{base}/flow-runs/flow-run/{run_id}" if base and run_id else ""

    @property
    def run_key(self) -> str:
        return str(self._parameters.get("run_key") or "")

    @property
    def environment(self) -> str:
        """The environment of the process, or the ``env`` parameter when that one is invalid."""
        try:
            return str(Environment.resolve())
        except ConfigError:
            return str(self._parameters.get("env"))

    @property
    def duration_seconds(self) -> float | None:
        """Run time as Prefect recorded it; ``None`` when it has none yet."""
        recorded = getattr(self.flow_run, "total_run_time", None)
        if recorded is None:
            return None
        seconds = recorded.total_seconds()
        return seconds if seconds > 0 else None

    @property
    def _parameters(self) -> dict[str, Any]:
        return getattr(self.flow_run, "parameters", None) or {}


__all__ = ["NotifyEvent"]
