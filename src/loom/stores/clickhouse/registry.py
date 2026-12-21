"""ClickHouse connection registry: client lifecycle plus fail-closed startup checks.

The registry is an async context manager. Entering it creates one client per
configured connection, asserts per-query role support on the driver and runs
the sentinel-role startup probe; leaving it closes every client.
:meth:`ClickHouseConnectionRegistry.check` runs the same checks and probe on
temporary clients, so a prefork parent probes once before forking and its
children open without probing again.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

import msgspec

from loom.connections.clickhouse.client import async_client_options
from loom.core.config.convert import convert_config
from loom.core.config.errors import ConfigError
from loom.core.errors import InvalidUse
from loom.core.log_names import LogEvent

if TYPE_CHECKING:
    from loom.core.environment import Environment
from loom.core.stores.event import StoresKey
from loom.core.stores.sql.abc import UnknownConnectionError
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig
from loom.stores.clickhouse._client import (
    AsyncClickHouseClient,
    ClickHouseClientFactory,
    DatabaseError,
    create_driver_client,
    enable_repeated_query_params,
    sanitize_backend_error,
    supports_repeated_query_params,
)
from loom.stores.clickhouse.executor import ClickHouseSqlExecutor

_logger = logging.getLogger(__name__)


class ClickhouseEvent(LogEvent):
    """The events the ClickHouse store logs."""

    CLIENT_CLOSE_FAILED = "loom.clickhouse.client_close_failed"


_PROBE_SQL = "SELECT 1"
_SENTINEL_ROLE = "loom_probe_sentinel_role_does_not_exist"
_UNKNOWN_ROLE_CODE_RE = re.compile(r"\bcode:\s*511\b", re.IGNORECASE)


class ClickHouseConnectionRegistry:
    """Owns the ClickHouse clients and executors for every named connection.

    Usable only as an async context manager: clients exist between
    ``__aenter__`` and ``__aexit__``, which eliminates any intermediate
    started/stopped state. Startup is fail-closed: a driver without per-query
    role support or a server that silently ignores roles aborts the enter and
    closes everything created so far. Once :meth:`check` has passed, entering
    skips the network probe and keeps the driver checks.

    Args:
        config: Parsed ``sql:`` section with the named connections.
        client_factory: Factory receiving the exact ``get_async_client``
            keyword arguments. Defaults to the real driver factory.

    Example::

        async with ClickHouseConnectionRegistry(config=sql_config) as registry:
            executor = registry.executor("analytics")
    """

    def __init__(
        self,
        *,
        config: SqlConfig,
        client_factory: ClickHouseClientFactory | None = None,
    ) -> None:
        self._config = config
        self._client_factory = client_factory
        self._clients: dict[str, AsyncClickHouseClient] = {}
        self._executors: dict[str, ClickHouseSqlExecutor] = {}
        self._entered = False
        self._probed = False

    @classmethod
    def from_config(cls, raw: Mapping[str, Any], *, environment: Environment | None) -> Self:
        """Build a registry from the raw ``sql:`` section mapping.

        Args:
            raw: Mapping shaped like the ``sql:`` config section
                (``{"connections": {...}}``).
            environment: The environment the configuration serves (see
                :func:`~loom.core.config.convert.convert_config`).

        Returns:
            A registry over the validated configuration.

        Raises:
            ConfigError: When the mapping holds a retired key or fails
                ``SqlConfig`` validation.
        """
        SqlConfig.reject_retired(raw)
        try:
            config = convert_config(raw, SqlConfig, strict=False, environment=environment)
        except msgspec.ValidationError as exc:
            raise ConfigError(f"Invalid 'sql' config section: {exc}") from exc
        return cls(config=config)

    async def check(self) -> None:
        """Verify and probe one temporary client per connection, then close them all.

        Opens nothing that outlives the call. After it passes, entering the
        registry no longer runs the probe: a prefork child inherits the
        result and does not repeat it.

        Raises:
            ImportError: When ``clickhouse-connect`` is missing and no custom
                factory was provided.
            ConfigError: When a client lacks per-query role support or the
                startup probe detects that roles are silently ignored.
        """
        factory = self._factory
        clients: dict[str, AsyncClickHouseClient] = {}
        try:
            for name, connection in self._config.connections.items():
                client = await factory(**self._client_kwargs(connection))
                clients[name] = client
                role_check = _ConnectionRoleCheck(name, connection, client)
                role_check.require_transport()
                await role_check.probe()
        finally:
            await self._aclose_all(clients)
        self._probed = True

    async def __aenter__(self) -> Self:
        """Create and verify one client per configured connection; probe unless checked.

        Raises:
            ImportError: When ``clickhouse-connect`` is missing and no custom
                factory was provided.
            ConfigError: When a client lacks per-query role support or, when
                :meth:`check` has not passed, the startup probe detects that
                roles are silently ignored.
        """
        factory = self._factory
        try:
            for name, connection in self._config.connections.items():
                await self._open_connection(name, connection, factory)
        except BaseException:
            await self._aclose_clients()
            raise
        self._entered = True
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Close every client created on enter."""
        self._entered = False
        await self._aclose_clients()

    def executor(self, name: str) -> ClickHouseSqlExecutor:
        """Return the executor of the connection *name*.

        Args:
            name: Configured connection name.

        Returns:
            The executor bound to that connection.

        Raises:
            InvalidUse: When the registry was not entered as a context.
            UnknownConnectionError: When *name* is not configured.
        """
        if not self._entered:
            raise InvalidUse(
                "ClickHouseConnectionRegistry must be entered before use: "
                "wrap it in 'async with registry:' to open the connections"
            )
        executor = self._executors.get(name)
        if executor is None:
            raise UnknownConnectionError(name)
        return executor

    async def _open_connection(
        self,
        name: str,
        connection: SqlConnectionConfig,
        factory: ClickHouseClientFactory,
    ) -> None:
        client = await factory(**self._client_kwargs(connection))
        self._clients[name] = client
        role_check = _ConnectionRoleCheck(name, connection, client)
        role_check.require_transport()
        if not self._probed:
            await role_check.probe()
        self._executors[name] = ClickHouseSqlExecutor(client=client, config=connection)

    @property
    def _factory(self) -> ClickHouseClientFactory:
        return self._client_factory if self._client_factory is not None else create_driver_client

    async def _aclose_clients(self) -> None:
        """Close every client in isolation: one failing close never leaks the rest."""
        await self._aclose_all(self._clients)
        self._executors.clear()

    async def _aclose_all(self, clients: dict[str, AsyncClickHouseClient]) -> None:
        """Close every client of *clients* in isolation, then forget them."""
        for name, client in clients.items():
            try:
                await client.close()
            except Exception:
                _logger.warning(
                    ClickhouseEvent.CLIENT_CLOSE_FAILED,
                    extra={StoresKey.CONNECTION: name},
                    exc_info=True,
                )
        clients.clear()

    def _client_kwargs(self, connection: SqlConnectionConfig) -> dict[str, Any]:
        """Exact ``get_async_client`` keyword arguments for one connection."""
        extra: dict[str, Any] = {
            "autogenerate_session_id": False,
        }
        if not connection.readonly:
            extra["query_retries"] = 0
        return async_client_options(connection, **extra)


class _ConnectionRoleCheck:
    """Verify that a connection's driver and server enforce per-query roles."""

    def __init__(
        self, name: str, connection: SqlConnectionConfig, client: AsyncClickHouseClient
    ) -> None:
        self._name = name
        self._connection = connection
        self._client = client

    def require_transport(self) -> None:
        """Check driver support and enable repeated role parameters when needed."""
        self._require_role_transport_setting()
        self._require_multi_role_transport()

    @property
    def _roles_configured(self) -> bool:
        return bool(self._connection.allowed_roles) or self._connection.default_role is not None

    def _require_role_transport_setting(self) -> None:
        if "role" in self._client.valid_transport_settings:
            return
        raise ConfigError(
            f"SQL connection {self._name!r}: the ClickHouse client does not accept 'role' "
            "as a per-query transport setting (requires clickhouse-connect >= 0.9.2)"
        )

    def _require_multi_role_transport(self) -> None:
        """Fail-closed check for connections that can ever apply more than one role.

        ClickHouse only accepts several roles as repeated HTTP parameters. A driver
        that cannot emit them would send an invalid single role, so a multi-role
        allowlist aborts startup instead of failing at the first such query.
        """
        if len(self._connection.allowed_roles) <= 1:
            return
        enable_repeated_query_params()
        if supports_repeated_query_params():
            return
        raise ConfigError(
            f"SQL connection {self._name!r}: 'allowed_roles' declares "
            f"{len(self._connection.allowed_roles)} roles but the installed "
            "clickhouse-connect cannot send one 'role' HTTP parameter per role, "
            "which is the only form ClickHouse accepts for multiple roles; "
            "aborting startup fail-closed"
        )

    async def probe(self) -> None:
        """Fail-closed startup probe: a nonexistent sentinel role must be rejected.

        The probe issues a privilege-free ``SELECT 1`` carrying a sentinel role
        that does not exist. A healthy server rejects it with error code 511
        (UNKNOWN_ROLE); silent success means per-query roles are ignored and
        startup must abort.
        """
        if not self._roles_configured:
            return
        try:
            await self._client.query(_PROBE_SQL, settings={"role": _SENTINEL_ROLE})
        except DatabaseError as exc:
            if _UNKNOWN_ROLE_CODE_RE.search(str(exc)):
                return
            raise ConfigError(
                f"SQL connection {self._name!r}: startup role probe failed unexpectedly: "
                f"{sanitize_backend_error(str(exc))}"
            ) from exc
        raise ConfigError(
            f"SQL connection {self._name!r}: the ClickHouse server accepted a nonexistent "
            "sentinel role, so per-query role enforcement is not active (requires "
            "ClickHouse >= 24.4); aborting startup fail-closed"
        )
