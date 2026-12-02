"""Typed configuration for the backend-agnostic ``sql:`` section.

Parsed via ``ctx.section(ConfigSection.SQL, SqlConfig)``. Validation is fail-fast:
invalid values abort the parse and surface as
:class:`~loom.core.config.errors.ConfigError` through the config loader.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Literal

import msgspec

from loom.core.config import reject_retired_keys
from loom.core.config.errors import ConfigError
from loom.core.connections.clickhouse import ClickHouseConnection
from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import RedactedMap
from loom.core.model.types import PositiveInt

_ROLE_PATTERN = re.compile(r"^\w+$", re.ASCII)

_IDENTITY_BOUND_AUTH = "identity"

_PINNED_DSN_OPTIONS = frozenset(
    {
        "autogenerate_session_id",
        "session_id",
        "query_retries",
        "role",
        "readonly",
        "username",
        "user",
        "password",
    }
)


class SqlEndpointConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Opt-in REST endpoint settings for a SQL connection.

    Attributes:
        enabled: Whether to mount the generic ``POST /sql/{name}`` endpoint.
            Defaults to ``False`` (double opt-in).
        auth: Mandatory when ``enabled``: ``"identity"`` (the framework
            authenticates the caller with the configured mechanism and binds
            roles to their verified identity) or ``"external"`` (explicit
            acknowledgement that the operator provides authentication, with no
            identity the framework can read).  Any other value fails the
            parse.
        path: Mount path override. Defaults to ``/sql/{name}`` when ``None``.
        include_in_schema: Whether the endpoint appears in the OpenAPI schema.
    """

    enabled: bool = False
    auth: Literal["identity", "external"] | None = None
    path: str | None = None
    include_in_schema: bool = False

    @property
    def is_identity_bound(self) -> bool:
        """Whether this endpoint requires an identity the framework can read.

        Returns:
            ``True`` for ``"identity"``.
        """
        return self.auth == _IDENTITY_BOUND_AUTH

    @property
    def is_mounted(self) -> bool:
        """Whether the endpoint is served: enabled, and with an explicit ``auth`` (double opt-in).

        Returns:
            ``True`` for an enabled endpoint of either auth mode.
        """
        return self.enabled and self.auth is not None

    def mount_path(self, name: str) -> str:
        """Return where the endpoint of connection ``name`` is mounted."""
        return self.path or f"/sql/{name}"


class SqlConnectionConfig(ClickHouseConnection, frozen=True, kw_only=True):
    """Named SQL connection: the ClickHouse connection plus role policy and limits.

    Every key of :class:`~loom.core.connections.ClickHouseConnection` applies,
    as in every other context reading ClickHouse; this context bounds the
    driver timeouts by default (10 s / 60 s) instead of leaving them to it.

    Attributes:
        backend: Backend identifier. Only ``"clickhouse"`` is supported; any
            other value fails the parse.
        url: Backend DSN. Canonically injected via environment or secret
            resolver, never inline.
        username: Driver username, handed to the driver as an explicit
            argument. Takes precedence over any credential embedded in
            ``url``.
        password: Driver password, handed to the driver as an explicit
            argument. Unlike a DSN credential it is never URL-parsed, so any
            character is safe (a ``#`` inside a DSN password truncates it as
            a fragment delimiter and the driver does not unescape quoted
            ones), and it never appears in ``repr`` or in dumps of ``url``.
        allowed_roles: Ceiling of roles this connection may ever apply — the
            last barrier, not a per-caller permission. Empty means every
            caller-provided role is rejected (fail-closed). A mounted endpoint
            with a non-empty allowlist requires the ``sql_endpoint.auth`` mode
            that binds roles to a verified identity.
        default_role: Role applied when the request carries none. Without it,
            a request without role is refused. Never a fallback for a request
            whose roles are bound to verified claims.
        readonly: Whether queries run in read-only mode. Defaults to ``True``.
        default_limit: Row limit applied when the request brings none.
        max_limit: Hard cap for any requested limit.
        max_execution_time: Per-query execution timeout in seconds, above
            zero: ``0`` means no limit to ClickHouse.
        max_sql_bytes: Maximum accepted SQL statement size in bytes.
        connect_timeout: Driver connect timeout in seconds, above zero.
        read_timeout: Seconds to send a query or receive its response, above
            zero.
        executor_threads: Async client thread pool size, above zero (driver
            default if ``None``).
        pool: HTTP connections the client keeps; ``pool.size`` above zero
            (driver default if ``None``).
        settings: Extra backend settings handed to the executor at
            construction. They can never override the policy and never
            show in a repr.
        sql_endpoint: Optional REST endpoint settings for this connection.

    Raises:
        InvalidValue: On invalid role format, ``default_limit`` above
            ``max_limit``, or an enabled endpoint without role/auth, including
            a non-empty allowlist under an auth mode that carries no verified
            identity. Surfaced as ``ConfigError`` when parsed through the
            config loader.
    """

    backend: Literal["clickhouse"]
    allowed_roles: tuple[str, ...] = ()
    default_role: str | None = None
    readonly: bool = True
    default_limit: int = 1000
    max_limit: int = 10000
    max_execution_time: PositiveInt = 30
    max_sql_bytes: int = 262144
    connect_timeout: PositiveInt = 10
    read_timeout: PositiveInt = 60
    settings: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    sql_endpoint: SqlEndpointConfig = msgspec.field(default_factory=SqlEndpointConfig)

    def __post_init__(self) -> None:
        super().__post_init__()
        self._refuse_pinned_dsn_options()
        self._check_roles()
        self._check_limits()
        self._check_endpoint()

    def needs_identity_binding(self, *, mechanism_binds_roles: bool) -> bool:
        """Whether the allowlist would be left for the caller to pick from.

        A connection allowing several roles only makes sense when something
        binds a caller to a subset of them; without that binding the allowlist
        stops being a ceiling and becomes a menu.

        Args:
            mechanism_binds_roles: Whether the authentication mechanism binds
                roles to the verified caller identity.

        Returns:
            ``True`` when the configuration is unsafe as it stands.
        """
        return bool(self.allowed_roles) and not mechanism_binds_roles

    def require_identity_binding(self, connection: str, *, mechanism_binds_roles: bool) -> None:
        """Refuse a multi-role connection that no mechanism binds to the caller identity.

        Args:
            connection: Name of this connection, for the message.
            mechanism_binds_roles: Whether the authentication mechanism binds
                roles to the verified caller identity.

        Raises:
            ConfigError: When :meth:`needs_identity_binding` holds.
        """
        if not self.needs_identity_binding(mechanism_binds_roles=mechanism_binds_roles):
            return
        raise ConfigError(
            f"SQL connection {connection!r}: 'allowed_roles' is not empty but no "
            "authentication mechanism binds a role to the caller identity. Without that "
            "binding any authenticated caller could pick any allowlisted role. Either "
            "configure a mechanism that provides roles (for JWT: "
            "'app.rest.auth.jwt.roles_claim'), or leave 'allowed_roles' empty and pin a "
            "single 'default_role'."
        )

    def bound_mechanism(self, mechanism: str | None) -> str | None:
        """Narrow the application-wide role-binding *mechanism* to this connection.

        A connection with an empty allowlist is single-role by config, so
        binding its roles to the identity would intersect against nothing and
        deny every request.

        Returns:
            *mechanism* when this connection allows roles, else ``None``.
        """
        return mechanism if self.allowed_roles else None

    def effective_roles_label(self, roles: tuple[str, ...]) -> str:
        """Label the roles a query runs with; no role means ``default_role``.

        Returns:
            The comma-joined *roles*, or ``default_role`` (``""`` without one)
            when *roles* is empty.
        """
        if roles:
            return ",".join(roles)
        return self.default_role or ""

    def effective_limit(self, requested: int | None) -> int:
        """The row limit of one query: ``min(requested or default_limit, max_limit)``."""
        limit = requested if requested is not None else self.default_limit
        return min(limit, self.max_limit)

    def admits_statement(self, sql: str) -> bool:
        """Whether *sql*, encoded as UTF-8, fits within ``max_sql_bytes``."""
        return len(sql.encode("utf-8")) <= self.max_sql_bytes

    def _refuse_pinned_dsn_options(self) -> None:
        pinned = sorted({name.lower() for name in self.url.query_names()} & _PINNED_DSN_OPTIONS)
        if pinned:
            raise InvalidValue(
                f"the url's query sets {', '.join(pinned)}, which the SQL service decides; "
                "remove it from the url (credentials go in 'username' and 'password')"
            )

    def _check_roles(self) -> None:
        for role in (*self.allowed_roles, self.default_role):
            if role is not None and not _ROLE_PATTERN.fullmatch(role):
                raise InvalidValue(
                    "An SQL role must contain only ASCII letters, digits or underscores"
                )

    def _check_limits(self) -> None:
        if self.default_limit > self.max_limit:
            raise InvalidValue("default_limit must not exceed max_limit")

    def _check_endpoint(self) -> None:
        if not self.sql_endpoint.enabled:
            return
        if not self.allowed_roles and self.default_role is None:
            raise InvalidValue(
                "sql_endpoint.enabled requires a 'default_role' or a non-empty "
                "'allowed_roles' on the connection"
            )
        if self.allowed_roles and not self.sql_endpoint.is_identity_bound:
            raise InvalidValue(
                "sql_endpoint.enabled with a non-empty 'allowed_roles' requires "
                f"'sql_endpoint.auth: {_IDENTITY_BOUND_AUTH}': it is the only mode whose "
                "verified identity can bind a caller to a subset of the allowlist. With "
                "another auth mode the endpoint would let any caller pick any "
                "allowlisted role. Either switch the auth mode, or leave 'allowed_roles' "
                "empty and pin a single 'default_role'"
            )


class SqlConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Root of the ``sql:`` config section.

    Attributes:
        connections: Named SQL connections available to the query service.
    """

    connections: dict[str, SqlConnectionConfig]

    def mounted_endpoints(self) -> tuple[str, ...]:
        """Name the connections whose endpoint is mounted: enabled, with an explicit ``auth``."""
        return tuple(
            name
            for name, connection in self.connections.items()
            if connection.sql_endpoint.is_mounted
        )


def reject_retired_sql_keys(raw: object, path: str = "sql") -> None:
    """Fail when a connection of the ``sql`` section *raw*, read from *path*, holds a retired key.

    Raises:
        ConfigError: Naming the retired key and its replacement.
    """
    if not isinstance(raw, Mapping):
        return
    connections = raw.get("connections")
    if not isinstance(connections, Mapping):
        return
    for name, connection in connections.items():
        reject_retired_keys(connection, f"{path}.connections.{name}", SqlConnectionConfig)
