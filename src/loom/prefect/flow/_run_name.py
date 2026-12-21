"""Compute the display name shown for each flow run in the Prefect UI."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from loom.etl.deployment._params import COMPACT_TIMESTAMP, render_value
from loom.etl.deployment._placeholders import resolve_placeholder
from loom.prefect.flow._common import prefect_run_anchor
from loom.prefect.flow._kind import FlowKind

_UNSAFE_CHARS = re.compile(r"[^a-zA-Z0-9_\-]")


@dataclass(frozen=True, slots=True)
class RunNamePolicy:
    """The callable Prefect takes as ``flow_run_name=`` to name each run.

    The first that applies names the run:

    1. ``<run_key>-<HHMMSS>``, with the ``run_key`` parameter, when the flow
       takes one.
    2. ``<value of the run key field>-<HHMMSS>``.
    3. The scheduled start of the run, to the minute in UTC.
    4. The current UTC timestamp.

    Args:
        run_key_field: Parameter whose value identifies the unit of work, or
            ``None``.
        kind: Kind of flow; only an ETL flow takes a ``run_key`` parameter that
            names the run.
    """

    run_key_field: str | None
    kind: FlowKind = FlowKind.ETL

    def __call__(self, **params: Any) -> str:
        """Return the name of the current run, reading its parameters when none are given."""
        params = params or self._stored_params()
        anchor = prefect_run_anchor()
        now = datetime.now(tz=UTC)
        launched = params.get("run_key") if self.kind.names_run_by_run_key else None
        work = launched or self._field_value(params, anchor)
        if work is not None:
            return f"{work}-{now:%H%M%S}"
        if anchor is not None:
            return anchor.strftime("%Y-%m-%dT%H:%M")
        return now.strftime(COMPACT_TIMESTAMP)

    def _field_value(self, params: dict[str, Any], anchor: datetime | None) -> str | None:
        """Render the run key field with only the characters a run name keeps."""
        value = params.get(self.run_key_field) if self.run_key_field else None
        if value is None:
            return None
        return _UNSAFE_CHARS.sub("_", render_value(resolve_placeholder(value, anchor=anchor)))

    @staticmethod
    def _stored_params() -> dict[str, Any]:
        try:
            from prefect.runtime import flow_run  # noqa: PLC0415

            return dict(flow_run.parameters or {})
        except Exception:  # noqa: BLE001
            return {}


__all__ = ["RunNamePolicy"]
