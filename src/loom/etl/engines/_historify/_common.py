"""Spec helpers shared by the Historify transforms and engines."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from loom.etl.declarative.target._history import HistorifySpec, HistoryDateType

_DATE_DELTA = timedelta(days=1)
_TS_DELTA = timedelta(microseconds=1)


def log_run_cols(spec: HistorifySpec) -> list[str]:
    """Return the columns whose change starts a new LOG run: ``track`` plus the delete marker.

    Including the marker keeps a tombstone from collapsing into the run it closes.
    """
    marker = [spec.delete_marker] if spec.delete_marker is not None else []
    return [*(spec.track or ()), *marker]


def prev_period_value(eff_date: Any, spec: HistorifySpec) -> Any:
    """Return one unit before eff_date (one day or one microsecond)."""
    delta = _DATE_DELTA if spec.date_type is HistoryDateType.DATE else _TS_DELTA
    return eff_date - delta
