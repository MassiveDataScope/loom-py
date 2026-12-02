"""The pymongo island: the one module of loom that builds a MongoDB client.

Loaded with :func:`~loom.connections.mongo.loader.mongo_island`. Options
passed as keywords win over those of the URL, as in the driver.
"""

from __future__ import annotations

from typing import Any

import pymongo
from pymongo.server_api import ServerApi

from loom.core.connections.mongo.config import MongoConnection
from loom.core.model.redaction import reveal_for_driver


class MongoIsland:
    """Build PyMongo clients for one connection, with the caller's context options."""

    def __init__(self, connection: MongoConnection) -> None:
        self.connection = connection

    def build_mongo_client(self, **extra: Any) -> pymongo.MongoClient[Any]:
        """Build a synchronous client that connects lazily."""
        return pymongo.MongoClient(**self._options(extra))

    def build_async_mongo_client(self, **extra: Any) -> pymongo.AsyncMongoClient[Any]:
        """Build an asynchronous client that connects lazily."""
        return pymongo.AsyncMongoClient(**self._options(extra))

    def _options(self, extra: dict[str, Any]) -> dict[str, Any]:
        connection = self.connection
        built = reveal_for_driver(connection.client_options())
        if connection.server_api_version is not None:
            built["server_api"] = ServerApi(connection.server_api_version)
        reserved = connection.reserved_context_names(built, extra)
        return connection.merge_extra(built, extra, reserved=reserved)


__all__ = ["MongoIsland"]
