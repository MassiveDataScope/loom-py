"""A ``stores.<name>`` Postgres section as the ETL connects to it through ADBC."""

from __future__ import annotations

import math
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Final

from loom.connections.aws import RdsAuthToken
from loom.connections.postgres import postgres_island
from loom.core.config import ConfigError
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model.redaction import reveal_for_driver
from loom.core.stores.catalog import StoreSpec
from loom.core.stores.database import DatabaseConfig

if TYPE_CHECKING:
    from adbc_driver_manager import dbapi

    from loom.connections.postgres import PostgresIsland

_POSTGRES: Final = "postgresql"
_STATEMENT_TIMEOUT: Final = "command_timeout"
"""The asyncpg argument ``read_timeout`` becomes, a ``statement_timeout`` here."""
_LIBPQ_KEYS: Final = frozenset(
    {
        "application_name",
        "channel_binding",
        "client_encoding",
        "connect_timeout",
        "dbname",
        "gssencmode",
        "host",
        "hostaddr",
        "keepalives",
        "keepalives_count",
        "keepalives_idle",
        "keepalives_interval",
        "krbsrvname",
        "options",
        "passfile",
        "password",
        "port",
        "service",
        "sslcert",
        "sslcrl",
        "sslkey",
        "sslmode",
        "sslnegotiation",
        "sslrootcert",
        "target_session_attrs",
        "user",
    }
)
_ASYNCPG_KEYS: Final = {"timeout": "connect_timeout", "ssl": "sslmode"}
_INSUFFICIENT_PRIVILEGE: Final = "42501"
_ROW_SECURITY: Final = "row-level security"
_QUOTED_INPUT: Final = ': "'
"""What precedes the rejected text in ``invalid input syntax for type uuid: "text"``."""
_PRIMARY_MESSAGE: Final = b"PG_DIAG_MESSAGE_PRIMARY"
"""The message that names the constraint; the detail beside it carries the row's values."""


class PostgresAccess:
    """One connection per transaction on the Postgres store of a section, closed after it.

    With ``rds_iam`` in the section, the server is verified and each transaction
    logs in with an IAM token, reused while it is fresh.

    Args:
        spec: The ``stores.<name>`` section, whose backend is ``sqlalchemy``.
        island: What opens the connections; the ADBC island when omitted.

    Raises:
        ConfigError: When the section does not decode, its URL is not Postgres, or a
            URL query parameter or ``connect_args`` key has no libpq equivalent.
        MissingExtraError: When the ``etl-postgres`` extra is not installed, or the
            ``aws`` extra with ``rds_iam``.
    """

    def __init__(self, spec: StoreSpec, island: PostgresIsland | None = None) -> None:
        self._island = island or postgres_island()
        self._path = spec.path
        config = spec.decode(DatabaseConfig)
        if config.backend_name != _POSTGRES:
            raise ConfigError(
                f"{spec.path}.url is not a {_POSTGRES}:// URL, and the ETL reads "
                "Postgres stores only"
            )
        url = self._island.parse_url(config.url.reveal())
        options = reveal_for_driver(config.client_options())
        timeout = options.pop(_STATEMENT_TIMEOUT, None)
        parameters: dict[str, object] = {
            "host": url.host,
            "port": url.port,
            "user": url.username,
            "password": url.password,
            "dbname": url.database,
        }
        parameters.update(self._libpq(url.query, f"{spec.path}.url query parameter "))
        parameters.update(self._libpq(options, f"{spec.path}.connect_args."))
        if config.username is not None:
            parameters["user"] = config.username
        if config.password is not None:
            parameters["password"] = config.password.reveal()
        self._token: RdsAuthToken | None = None
        if config.rds_iam is not None:
            parameters["sslmode"] = "verify-full"
            self._token = RdsAuthToken(
                config.rds_iam,
                host=str(parameters["host"]),
                port=url.port,
                username=str(parameters["user"]),
            )
            parameters["port"] = self._token.port
        self._conninfo = " ".join(
            f"{key}={self._quoted(value)}" for key, value in parameters.items() if value is not None
        )
        self._isolation: tuple[str, ...] = ()
        if config.isolation_level is not None:
            self._isolation = (f"SET TRANSACTION ISOLATION LEVEL {config.isolation_level}",)
        self._settings = ["SET LOCAL row_security = off", "SET LOCAL TIME ZONE 'UTC'"]
        if timeout is not None:
            self._settings.append(f"SET LOCAL statement_timeout = {int(timeout * 1000)}")

    @contextmanager
    def read_only(self, table: str) -> Generator[dbapi.Cursor]:
        """Open a connection, and a read-only transaction that hides no row of *table*.

        Args:
            table: Logical table being read, named by the errors.

        Raises:
            InvalidUse: When a row-level security policy would filter the rows.
        """
        with self._transaction(table, "SET TRANSACTION READ ONLY") as (_, cursor):
            yield cursor

    @contextmanager
    def read_write(self, table: str) -> Generator[dbapi.Cursor]:
        """Open a connection and a transaction that commits when the block succeeds.

        An error leaves the block without a commit, so the server rolls everything back.

        Args:
            table: Logical table being written, named by the errors.

        Raises:
            InvalidUse: When a row-level security policy applies to the role.
            InvalidValue: When a constraint or a column type refuses a row; it names
                either and carries no value of the row.
        """
        try:
            with self._transaction(table) as (connection, cursor):
                yield cursor
                connection.commit()
        except (self._island.IntegrityError, self._island.DataError) as exc:
            diagnostics: dict[Any, bytes] = dict(exc.details)
            message = diagnostics.get(_PRIMARY_MESSAGE, b"rows refused").decode()
            message = message.partition(_QUOTED_INPUT)[0]
            raise InvalidValue(f"Table {table!r}: {message}") from None

    @contextmanager
    def _transaction(
        self, table: str, *mode: str
    ) -> Generator[tuple[dbapi.Connection, dbapi.Cursor]]:
        try:
            with self._island.connect(self._login()) as connection, connection.cursor() as cursor:
                for statement in (*self._isolation, *mode, *self._settings):
                    cursor.execute(statement)
                yield connection, cursor
        except self._island.ProgrammingError as exc:
            if exc.sqlstate != _INSUFFICIENT_PRIVILEGE or _ROW_SECURITY not in str(exc):
                raise
            raise InvalidUse(
                f"Table {table!r}: a row-level security policy applies to the role of "
                f"{self._path}, so it would not see every row and is refused. Use a role the "
                "policy does not apply to."
            ) from exc

    def _login(self) -> str:
        """The connection string of one transaction, with its IAM token when it takes one."""
        if self._token is None:
            return self._conninfo
        return f"{self._conninfo} password={self._quoted(self._token.current())}"

    @staticmethod
    def _libpq(options: Mapping[str, object], owner: str) -> dict[str, object]:
        """The driver *options* under their libpq names, *owner* naming them in errors."""
        translated: dict[str, object] = {}
        for key, value in options.items():
            name = _ASYNCPG_KEYS.get(key, key)
            scalar = isinstance(value, str | int | float) and not isinstance(value, bool)
            if name not in _LIBPQ_KEYS or not scalar:
                raise ConfigError(f"{owner}{key} has no libpq equivalent, which the ETL needs")
            translated[name] = math.ceil(float(str(value))) if name == "connect_timeout" else value
        return translated

    @staticmethod
    def _quoted(value: object) -> str:
        escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{escaped}'"


__all__ = ["PostgresAccess"]
