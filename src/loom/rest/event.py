"""What the REST layer logs and the fields of each record."""

from __future__ import annotations

from loom.core.log_names import LogEvent

__all__ = ["RestEvent"]


class RestEvent(LogEvent):
    """The events the REST layer logs."""

    COLUMNS_ALL_EXPOSED = "loom.rest.columns_all_exposed"
