"""Backend-agnostic SCD Type 2 transforms and HistorifyOps Protocol."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, Final

from loom.etl.declarative.target._history import HistorifyInputMode
from loom.etl.engines._historify._common import prev_period_value
from loom.etl.engines._historify._log import LogHistory
from loom.etl.engines._historify._ops import HistorifyOps
from loom.etl.engines._historify._snapshot import SnapshotHistory
from loom.etl.engines._historify._transform import HistoryTransform

HISTORY_TRANSFORMS: Final[Mapping[HistorifyInputMode, type[HistoryTransform[Any]]]] = (
    MappingProxyType(
        {
            HistorifyInputMode.SNAPSHOT: SnapshotHistory,
            HistorifyInputMode.LOG: LogHistory,
        }
    )
)

__all__ = [
    "HISTORY_TRANSFORMS",
    "HistorifyOps",
    "HistoryTransform",
    "LogHistory",
    "SnapshotHistory",
    "prev_period_value",
]
