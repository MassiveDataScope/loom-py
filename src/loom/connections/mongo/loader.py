"""The typed way to load the pymongo island, and what the island publishes.

Importing this module loads no SDK: :func:`mongo_island` loads
:mod:`loom.connections.mongo.client` through
:func:`~loom.core.plugins.optional.import_optional`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from loom.core.plugins.optional import import_optional

if TYPE_CHECKING:
    from loom.connections.mongo.client import MongoIsland

_ISLAND = "loom.connections.mongo.client"


def mongo_island() -> type[MongoIsland]:
    """Load the adapter for a PyMongo connection.

    Raises:
        MissingExtraError: When pymongo is not installed.
    """
    return cast("type[MongoIsland]", import_optional(_ISLAND, extra="mongo").MongoIsland)


__all__ = ["mongo_island"]
