"""How the MongoDB reader opens its client."""

from __future__ import annotations

import threading
from typing import Any

from loom.connections.mongo import mongo_island
from loom.core.connections import MongoConnection
from loom.core.errors import InvalidUse


class MongoAccess:
    """The one MongoDB client of a component, opened on first use.

    Args:
        connection: The ``storage.mongo`` connection, which names its database.
        client: Pre-built client.  Takes precedence over *connection*.
        database: Database read through a pre-built *client*.
        owner: Component named by the errors.
    """

    def __init__(
        self,
        connection: MongoConnection | None = None,
        client: Any | None = None,
        database: str = "",
        *,
        owner: str,
    ) -> None:
        self._connection = connection
        self._client = client
        self._database = database
        self._owner = owner
        self._lock = threading.Lock()

    def database(self) -> Any:
        """Return the database, opening the client the first time.

        Raises:
            InvalidUse: When neither a connection nor a client was given.
            MissingExtraError: When ``pymongo`` is not installed, naming the ``mongo`` extra.
        """
        with self._lock:
            if self._client is None:
                if self._connection is None:
                    raise InvalidUse(
                        f"{self._owner}: no client configured. Configure storage.mongo, "
                        "or pass a pymongo MongoClient and database name."
                    )
                self._client = mongo_island().build_mongo_client(self._connection)
                self._database = self._connection.database
            return self._client[self._database]


__all__ = ["MongoAccess"]
