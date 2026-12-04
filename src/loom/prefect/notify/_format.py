"""What every notifier shares: which states it reports and the run details it shows."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import msgspec

from loom.core.model import LoomFrozenStruct
from loom.prefect.notify._event import NotifyEvent

FAILURE_STATES = frozenset({"Failed", "Crashed"})


class NotifyFilter(LoomFrozenStruct, frozen=True, kw_only=True):
    """Which terminal states a notifier reports.

    Args:
        on_failure: Report ``"Failed"``.
        on_completion: Report ``"Completed"``.
        on_crashed: Report ``"Crashed"``; ``None`` follows ``on_failure``, and
            ``False`` leaves crashes to another channel, such as a Prefect
            server automation.

    Raises:
        ValueError: When a flag is not a boolean (``on_crashed`` may be
            ``None``).
    """

    on_failure: bool = True
    on_completion: bool = False
    on_crashed: bool | None = None

    def __post_init__(self) -> None:
        _require_boolean("on_failure", self.on_failure)
        _require_boolean("on_completion", self.on_completion)
        if self.on_crashed is not None:
            _require_boolean("on_crashed", self.on_crashed)

    @classmethod
    def from_mapping(cls, cfg: Mapping[str, Any]) -> NotifyFilter:
        """Read the filter keys of a ``notifications`` entry.

        A flag written as text (``"false"``, ``"true"``, ``"0"``, ``"1"``)
        reads as that boolean, as an ``${oc.env:...}`` value arrives; an
        absent or null key keeps its default.

        Raises:
            ValueError: When a flag is neither a boolean nor such text.
        """
        flags = {name: cfg[name] for name in cls.__struct_fields__ if cfg.get(name) is not None}
        try:
            return msgspec.convert(flags, type=cls, strict=False)
        except msgspec.ValidationError as exc:
            raise ValueError(f"notifications: a flag must be a boolean: {exc}") from exc

    def accepts(self, state: str) -> bool:
        """Return whether this filter reports *state*."""
        if state == "Crashed":
            return self.on_failure if self.on_crashed is None else self.on_crashed
        if state == "Failed":
            return self.on_failure
        return self.on_completion and state == "Completed"


def _require_boolean(name: str, value: object) -> None:
    if not isinstance(value, bool):
        raise ValueError(f"notifications: {name!r} must be a boolean, got {value!r}")


def title(event: NotifyEvent) -> str:
    """Return the name a notification is headed with: the event's label, else its flow."""
    return event.label or event.flow_name


def run_details(event: NotifyEvent) -> list[tuple[str, str]]:
    """Return the labelled run details of *event*, omitting absent ones."""
    details = [("run", event.flow_run_name)]
    if event.env:
        details.append(("env", event.env))
    if event.correlation_id:
        details.append(("correlation", event.correlation_id))
    if event.duration_seconds is not None:
        details.append(("duration", _format_duration(event.duration_seconds)))
    return details


def _format_duration(seconds: float) -> str:
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    m, s = divmod(s, 60)
    if m < 60:
        return f"{m}m {s:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h {m:02d}m {s:02d}s"


__all__ = ["FAILURE_STATES", "NotifyFilter", "run_details", "title"]
