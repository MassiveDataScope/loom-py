"""StorageLocator: the one reader of the table storage config.

A logical table resolves to its own ``storage.tables`` entry, else to its
path under ``storage.defaults.table_path``, else to the engine fallback:
Spark reads an unrouted table from the catalog by name, Polars refuses it.

A catalog name is qualified in :class:`Catalogs`: Spark qualifies a name only
with its route's catalog and leaves any other name to its session; Polars falls
back to ``default`` and refuses a name with no catalog, since it opens the table
at ``uc://catalog.schema.table``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from loom.core.config import ConfigError
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.storage._config import CatalogConnection, StorageEngine
from loom.etl.storage._location import (
    UNITY_CATALOG_SCHEME,
    CatalogLocation,
    PathLocation,
    TableLocation,
)

if TYPE_CHECKING:
    from loom.etl.storage._config import StorageConfig, TablePathConfig

_DEFAULT_CATALOG = "default"


@dataclass(frozen=True, slots=True)
class Catalogs:
    """The declared catalogs, which name a catalog table and hold its credentials.

    Args:
        connections: ``storage.catalogs``, by key.
        engine: The engine that reads the table: Polars opens it through
            delta-rs at ``uc://<name>``, Spark by its catalog name.
    """

    connections: Mapping[str, CatalogConnection]
    engine: StorageEngine

    def location_of(self, ref: str, catalog: str = "") -> TableLocation:
        """The location of the catalog table *ref*, under *catalog* when it is 2-part.

        A 3-part *ref* is used as is and a 2-part one goes under *catalog*.
        Otherwise Spark takes *ref* as is and resolves it in its session's
        current catalog, while Polars puts a 2-part *ref* under ``default``
        when that catalog is declared. The credentials are those of
        *catalog*, else of the catalog a 3-part name starts with, when declared.

        Raises:
            ConfigError: Polars has no catalog to put *ref* under.
        """
        name = self._qualified(ref, catalog)
        catalog_part = name.split(".")[0] if name.count(".") == 2 else ""
        options = self._credentials(catalog or catalog_part)
        if self.engine is StorageEngine.POLARS:
            return PathLocation(uri=f"{UNITY_CATALOG_SCHEME}{name}", storage_options=options)
        return CatalogLocation(name=name, storage_options=options)

    def _qualified(self, ref: str, catalog: str) -> str:
        """*ref* under its catalog by the rule of :meth:`location_of`."""
        parts = ref.split(".")
        if len(parts) == 3:
            return ref
        if len(parts) == 2 and catalog:
            return f"{catalog}.{ref}"
        if self.engine is StorageEngine.SPARK:
            return ref
        if len(parts) == 2 and _DEFAULT_CATALOG in self.connections:
            return f"{_DEFAULT_CATALOG}.{ref}"
        raise ConfigError(
            f"Catalog table {ref!r} names no catalog for Polars: use 'catalog.schema.table', "
            "set storage.tables[].catalog, or declare storage.catalogs.default."
        )

    def _credentials(self, key: str) -> dict[str, str]:
        """The delta-rs Unity Catalog options of catalog *key*; empty when it is not declared."""
        connection = self.connections.get(key)
        if connection is None:
            return {}
        options: dict[str, str] = {}
        if connection.workspace is not None:
            options["databricks_workspace_url"] = connection.workspace.reveal()
        if connection.token is not None:
            options["databricks_access_token"] = connection.token.reveal()
        return options


class StorageLocator:
    """Where each logical table lives, read once from the storage config.

    Args:
        routes: The location of each routed table, by logical name.
        root: The root unrouted tables live under; ``raw.orders`` is ``<root>/raw/orders``.
        catalogs: The catalogs an unrouted table is read from by name when
            there is no root; ``None`` refuses an unrouted table instead.
    """

    def __init__(
        self,
        *,
        routes: Mapping[str, TableLocation] | None = None,
        root: PathLocation | None = None,
        catalogs: Catalogs | None = None,
    ) -> None:
        self._routes = dict(routes or {})
        self._root = root
        self._catalogs = catalogs

    @classmethod
    def from_config(cls, config: StorageConfig, engine: StorageEngine) -> StorageLocator:
        """The locator of *config* for *engine*.

        Each ``storage.tables`` entry builds its location now, so a Polars
        catalog entry that names no catalog fails here. An unrouted table goes under
        ``storage.defaults.table_path``; without it, Spark reads it from the
        catalog by name and Polars refuses it.

        Raises:
            ConfigError: A Polars catalog entry names no catalog
                (see :meth:`Catalogs.location_of`).
        """
        catalogs = Catalogs(config.catalogs, engine)
        default_path = config.defaults.table_path
        return cls(
            routes={route.name: route.to_location(catalogs) for route in config.tables},
            root=default_path.to_location() if default_path is not None else None,
            catalogs=catalogs if engine is StorageEngine.SPARK else None,
        )

    @classmethod
    def from_catalogs(cls, config: StorageConfig) -> StorageLocator:
        """A Spark locator that reads every table from the catalogs of *config* by name.

        The routes and the default root of *config* do not apply.
        """
        return cls(catalogs=Catalogs(config.catalogs, StorageEngine.SPARK))

    @classmethod
    def under(cls, root: TablePathConfig) -> StorageLocator:
        """A locator that places every table under *root*."""
        return cls(root=root.to_location())

    def locate_table(self, ref: TableRef) -> TableLocation:
        """Where table *ref* lives: its route, else under the root, else in the catalog.

        Raises:
            ConfigError: *ref* has no route, there is no root and the engine
                has no catalog fallback.
        """
        route = self._routes.get(ref.ref)
        if route is not None:
            return route
        if self._root is not None:
            return self._root.child(ref)
        if self._catalogs is not None:
            return self._catalogs.location_of(ref.ref)
        raise ConfigError(
            f"No storage route configured for table {ref.ref!r}. "
            "Define storage.defaults.table_path or add a storage.tables entry."
        )


__all__ = ["Catalogs", "StorageLocator"]
