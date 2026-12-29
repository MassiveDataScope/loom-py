"""What the HTTP layer logs about authentication, errors and SQL, and each record's fields."""

from __future__ import annotations

from loom.core.log_names import LogEvent, LogKey, ValueKind

__all__ = ["HttpEvent", "HttpKey"]


class HttpEvent(LogEvent):
    """The authentication, error and SQL endpoint events the HTTP layer logs."""

    TOKEN_ISSUED = "loom.http.token_issued"  # noqa: S105
    TOKEN_SIGNING_FAILED = "loom.http.token_signing_failed"  # noqa: S105
    TOKEN_INVALID = "loom.http.token_invalid"  # noqa: S105
    TOKEN_TYPE_REFUSED = "loom.http.token_type_refused"  # noqa: S105
    TOKEN_KEY_UNKNOWN = "loom.http.token_key_unknown"  # noqa: S105
    TOKEN_ROLES_CLAIM_MISSING = "loom.http.token_roles_claim_missing"  # noqa: S105
    TOKEN_CLAIM_REFUSED = "loom.http.token_claim_refused"  # noqa: S105
    KEY_SET_UNREADABLE = "loom.http.key_set_unreadable"
    KEY_SET_UNUSABLE = "loom.http.key_set_unusable"
    KEY_SKIPPED = "loom.http.key_skipped"
    LOGIN_REFUSED = "loom.http.login_refused"
    LOGIN_UNAVAILABLE = "loom.http.login_unavailable"
    LOGOUT_INCOMPLETE = "loom.http.logout_incomplete"
    AUTHENTICATION_UNAVAILABLE = "loom.http.authentication_unavailable"
    AUTHENTICATION_REFUSED = "loom.http.authentication_refused"
    AUTHORIZATION_DENIED = "loom.http.authorization_denied"
    REQUEST_UNHANDLED = "loom.http.request_unhandled"
    HTTP_ERROR_SERVED = "loom.http.http_error_served"
    HTTP_ERROR_MISDECLARED = "loom.http.http_error_misdeclared"
    SQL_ENDPOINT_MOUNTED = "loom.http.sql_endpoint_mounted"
    SQL_ENDPOINT_FAILED = "loom.http.sql_endpoint_failed"
    SQL_ENDPOINT_UNHANDLED = "loom.http.sql_endpoint_unhandled"


class HttpKey(LogKey):
    """The fields of an HTTP record."""

    ERROR_CLASS = "loom.http.error_class"
    ROLES_BOUND = "loom.http.roles_bound", ValueKind.BOOLEAN
