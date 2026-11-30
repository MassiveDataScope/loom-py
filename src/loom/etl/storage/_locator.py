"""StorageLocator: the one reader of the table storage config.

A logical table resolves to its own ``storage.tables`` entry, else to its
path under ``storage.defaults.table_path``, else to its catalog table.

:class:`Catalogs` names a catalog table by the engine's rule: Spark qualifies a
name only with its route's catalog and leaves any other name to its session;
Polars falls back to ``default`` and refuses a name with no catalog, since it
opens the table at ``uc://catalog.schema.table`` with that catalog's credentials.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.core.model.redaction import RedactedMap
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

_DEFAULT_CATALOG: Final = "default"
"""The catalog key Polars puts a 2-part table under when its route names no catalog."""


@dataclass(frozen=True, slots=True)
class Catalogs:
    """The declared catalogs, which name a catalog table for one engine.

    Args:
        connections: ``storage.catalogs``, by key.
        engine: The engine that reads the table: Spark by its catalog name,
            Polars through delta-rs at ``uc://<name>`` with the catalog's credentials.
    """

    connections: Mapping[str, CatalogConnection]
    engine: StorageEngine

    def location_of(self, ref: str, catalog: str = "") -> TableLocation:
        """The location of the catalog table *ref*, under *catalog* when it is 2-part.

        A 3-part *ref* is used as is and a 2-part one goes under *catalog*.
        Otherwise Spark takes *ref* as is and resolves it in its session's
        current catalog, while Polars puts a 2-part *ref* under ``default``
        when that catalog is declared. Polars reads the table with the
        credentials of *catalog*, else of the catalog the name starts with.

        Raises:
            ConfigError: Polars has no catalog to put *ref* under, or that
                catalog declares no workspace and token.
        """
        name, key = self._qualified(ref, catalog)
        if self.engine is StorageEngine.SPARK:
            return CatalogLocation(name)
        return PathLocation(f"{UNITY_CATALOG_SCHEME}{name}", self._credentials(key, ref))

    def _qualified(self, ref: str, catalog: str) -> tuple[str, str]:
        """The name of *ref* and the key of the catalog it is under, by :meth:`location_of`."""
        parts = ref.split(".")
        if len(parts) == 3:
            return ref, catalog or parts[0]
        if len(parts) == 2 and catalog:
            return f"{catalog}.{ref}", catalog
        if self.engine is StorageEngine.SPARK:
            return ref, ""
        if len(parts) == 2 and _DEFAULT_CATALOG in self.connections:
            return f"{_DEFAULT_CATALOG}.{ref}", _DEFAULT_CATALOG
        raise ConfigError(
            f"Polars cannot place table {ref!r}: route it to a path or to "
            "'catalog.schema.table', set storage.tables[].catalog for a 'schema.table' ref, "
            "set storage.defaults.table_path, or declare storage.catalogs.default."
        )

    def _credentials(self, key: str, ref: str) -> RedactedMap:
        """The delta-rs Unity Catalog options of catalog *key*, which holds *ref*."""
        connection = self.connections.get(key)
        if connection is None or connection.workspace is None or connection.token is None:
            raise ConfigError(
                f"Polars reads catalog table {ref!r} through Unity Catalog: "
                f"storage.catalogs.{key} must declare a non-empty workspace and token."
            )
        return RedactedMap(
            {
                "databricks_workspace_url": connection.workspace.reveal(),
                "databricks_access_token": connection.token.reveal(),
            }
        )


class StorageLocator:
    """Where each logical table lives, read once from the storage config.

    Args:
        routes: The location of each routed table, by logical name.
        root: The root unrouted tables live under; ``raw.orders`` is ``<root>/raw/orders``.
        catalogs: The catalogs an unrouted table is read from when there is no
            root; ``None`` refuses an unrouted table instead.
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
    def from_config(cls, config: StorageConfig) -> StorageLocator:
        """The locator of *config*, for the engine it declares.

        Each ``storage.tables`` entry builds its location now, so a Polars
        catalog entry with no catalog or no credentials fails here. An unrouted
        table goes under ``storage.defaults.table_path``, else to its catalog table.

        Raises:
            ConfigError: A Polars catalog entry cannot be placed (see
                :meth:`Catalogs.location_of`).
        """
        catalogs = Catalogs(config.catalogs, StorageEngine(config.engine))
        default_path = config.defaults.table_path
        return cls(
            routes={route.name: route.to_location(catalogs) for route in config.tables},
            root=default_path.to_location() if default_path is not None else None,
            catalogs=catalogs,
        )

    @classmethod
    def under(cls, root: TablePathConfig) -> StorageLocator:
        """A locator that places every table under *root*."""
        return cls(root=root.to_location())

    def locate_table(self, ref: TableRef) -> TableLocation:
        """Where table *ref* lives: its route, else under the root, else in the catalog.

        Raises:
            ConfigError: *ref* has no route, there is no root and no catalog
                places it (see :meth:`Catalogs.location_of`).
        """
        route = self._routes.get(ref.ref)
        if route is not None:
            return route
        if self._root is not None:
            return self._root.child(ref)
        if self._catalogs is None:
            raise ConfigError(
                f"No storage route configured for table {ref.ref!r}. "
                "Define storage.defaults.table_path or add a storage.tables entry."
            )
        return self._catalogs.location_of(ref.ref)

    def locate_path(self, ref: TableRef) -> PathLocation:
        """The path table *ref* lives at, for a reader that opens Delta tables by path.

        Raises:
            InvalidUse: *ref* is a catalog table a Spark session opens by name.
            ConfigError: *ref* cannot be located (see :meth:`locate_table`).
        """
        match self.locate_table(ref):
            case PathLocation() as location:
                return location
            case CatalogLocation(name=name):
                raise InvalidUse(
                    f"Table {ref.ref!r} is the catalog table {name!r}, which a Spark session "
                    "opens by name; delta-rs opens Delta tables by path."
                )


__all__ = ["Catalogs", "StorageLocator"]
