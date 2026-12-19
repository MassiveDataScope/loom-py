"""How the ClickHouse reader, writer and client steps open their client."""

from __future__ import annotations

import threading
from typing import Any

from loom.connections.clickhouse import clickhouse_island
from loom.core.connections.clickhouse import ClickHouseConnection
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model.redaction import Dsn


class ClickHouseAccess:
    """The one ClickHouse client of a component, opened on first use.

    Args:
        url: ClickHouse DSN; a shortcut for ``connection=ClickHouseConnection(url=url)``.
        connection: The ``storage.clickhouse`` connection.  Mutually exclusive with *url*.
        client: Pre-built client.  Takes precedence over *url* and *connection*.
        owner: Component named by the errors.

    Raises:
        InvalidValue: When both *url* and *connection* are given.
    """

    def __init__(
        self,
        url: str | None = None,
        connection: ClickHouseConnection | None = None,
        client: Any | None = None,
        *,
        owner: str,
    ) -> None:
        if url and connection is not None:
            raise InvalidValue(f"{owner} takes 'url' or 'connection', not both")
        self._connection = ClickHouseConnection(url=Dsn(url)) if url else connection
        self._client = client
        self._owner = owner
        self._lock = threading.Lock()

    def open(self) -> Any:
        """Return the client, opening it the first time.

        Raises:
            InvalidUse: When neither a connection nor a client was given.
            MissingExtraError: When ``clickhouse-connect`` is not installed, naming
                the ``clickhouse`` extra.
        """
        with self._lock:
            if self._client is None:
                if self._connection is None:
                    raise InvalidUse(
                        f"{self._owner} requires storage.clickhouse to be configured, or "
                        "'url', 'connection' or 'client' at construction time."
                    )
                self._client = clickhouse_island().build_clickhouse_client(self._connection)
            return self._client


__all__ = ["ClickHouseAccess"]
