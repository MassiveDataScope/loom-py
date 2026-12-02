"""REST-layer constants: query parameter names, profile defaults, headers and error body keys."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType


class QueryParam(StrEnum):
    """Public query parameter names for REST list/filter/pagination routes.

    All values are plain strings at runtime (``StrEnum``), so they can be
    passed directly to any API expecting ``str`` — e.g. ``request.query_params.get``.

    Example::

        page = int(query_params.get(QueryParam.PAGE, 1))
    """

    PAGE = "page"
    LIMIT = "limit"
    PAGINATION = "pagination"
    AFTER = "after"
    CURSOR = "cursor"
    SORT = "sort"
    DIRECTION = "direction"
    PROFILE = "profile"


PROFILE_DEFAULT = "default"

LIMIT_DEFAULT = 50
"""Rows per page when the request brings no ``?limit=``, capped by the route maximum."""

WWW_AUTHENTICATE_HEADER = "WWW-Authenticate"
"""Header carrying the authentication challenge of a ``401`` response."""

RETRY_AFTER_HEADER = "Retry-After"
"""Header carrying the delay, in seconds, a ``429`` asks the caller to wait."""

LOCATION_HEADER = "Location"
"""Header carrying the URI of the resource a ``201`` created."""

BEARER_CHALLENGE: Mapping[str, str] = MappingProxyType({WWW_AUTHENTICATE_HEADER: "Bearer"})
"""The plain challenge of every 401 except a step-up refusal."""


class ErrorField(StrEnum):
    """Keys used in all HTTP error response bodies.

    Using ``StrEnum`` guarantees JSON serialisation produces plain strings
    while keeping references typo-proof and IDE-navigable.

    Example response body::

        {
            "code": "not_found",
            "message": "User with id=42 not found",
            "entity": "User",
            "id": 42,
            "trace_id": "abc-123"
        }
    """

    CODE = "code"
    MESSAGE = "message"
    TRACE_ID = "trace_id"
    ENTITY = "entity"
    ID = "id"
    VIOLATIONS = "violations"
    FIELD = "field"
    COMMITTED = "committed"
    REASON = "reason"
    MISSING = "missing"
