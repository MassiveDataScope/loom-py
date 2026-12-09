"""What the REST layer logs and the fields of each record."""

from __future__ import annotations

from loom.core.log_names import LogEvent, LogKey, ValueKind


class RestEvent(LogEvent):
    """The events the REST layer logs."""

    COLUMNS_ALL_EXPOSED = "loom.rest.columns_all_exposed"
    SQL_ENDPOINT_MOUNTED = "loom.rest.sql_endpoint_mounted"
    SQL_ENDPOINT_FAILED = "loom.rest.sql_endpoint_failed"
    SQL_ENDPOINT_UNHANDLED = "loom.rest.sql_endpoint_unhandled"


class RestKey(LogKey):
    """The fields of a REST record."""

    ROLES_BOUND = "loom.rest.roles_bound", ValueKind.BOOLEAN
