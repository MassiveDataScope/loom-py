"""StorageLocator: the one reader of the table storage config.

A logical table resolves to its own ``storage.tables`` entry, else to the
locator's fallback: its path under a root, or its catalog table, named by the
engine that reads it (see :mod:`loom.etl.storage._catalogs`).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from loom.core.errors import InvalidUse
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.storage._catalogs import Catalogs
from loom.etl.storage._config import StorageEngine
from loom.etl.storage._location import CatalogLocation, PathLocation, TableLocation

if TYPE_CHECKING:
    from loom.etl.storage._config import StorageConfig


class StorageLocator:
    """Where each logical table lives, read once from the storage config.

    Args:
        fallback: Where a table with no route lives: under this root
            (``raw.orders`` is ``<root>/raw/orders``), or in these catalogs.
        routes: The location of each routed table, by logical name.
        stores: The store of each table that has no Delta location, by logical name.
    """

    def __init__(
        self,
        fallback: PathLocation | Catalogs,
        *,
        routes: Mapping[str, TableLocation] | None = None,
        stores: Mapping[str, str] | None = None,
    ) -> None:
        self._fallback = fallback
        self._routes = dict(routes or {})
        self._stores = dict(stores or {})

    @classmethod
    def from_config(cls, config: StorageConfig, engine: StorageEngine) -> StorageLocator:
        """The locator of *config* for the tables *engine* reads.

        Each ``storage.tables`` entry builds its location now, so an entry
        *engine* cannot open fails here. A table with no route goes under
        ``storage.defaults.table_path``, else to its catalog table.

        Raises:
            ConfigError: A catalog entry cannot be placed (see
                :meth:`~loom.etl.storage.Catalogs.route_location`).
        """
        catalogs = Catalogs(config.catalogs, engine)
        default_path = config.defaults.table_path
        return cls(
            default_path.to_location() if default_path is not None else catalogs,
            routes={
                route.name: route.to_location(catalogs)
                for route in config.tables
                if not route.store
            },
            stores=config.store_routes,
        )

    def locate_table(self, ref: TableRef) -> TableLocation:
        """Where table *ref* lives: its route, else under the root, else in the catalog.

        Raises:
            InvalidUse: *ref* is routed to a store.
            UnplacedTableError: Nothing places *ref* for Polars.
            ConfigError: The catalog of *ref* declares no credentials for Polars.
        """
        if (store := self._stores.get(ref.ref)) is not None:
            raise InvalidUse(
                f"Table {ref.ref!r} is routed to the store {store!r} by storage.tables, "
                "so it has no Delta location."
            )
        route = self._routes.get(ref.ref)
        if route is not None:
            return route
        if isinstance(self._fallback, Catalogs):
            return self._fallback.unrouted_location(ref.ref)
        return self._fallback.child(ref)

    def locate_path(self, ref: TableRef) -> PathLocation:
        """The path table *ref* lives at, for a reader that opens Delta tables by path.

        Raises:
            InvalidUse: *ref* is a catalog table a Spark session opens by name, or
                is routed to a store.
            UnplacedTableError: Nothing places *ref* for Polars.
            ConfigError: The catalog of *ref* declares no credentials for Polars.
        """
        match self.locate_table(ref):
            case PathLocation() as location:
                return location
            case CatalogLocation(name=name):
                raise InvalidUse(
                    f"Table {ref.ref!r} is the catalog table {name!r}, which a Spark session "
                    "opens by name; delta-rs opens Delta tables by path."
                )


__all__ = ["StorageLocator"]
