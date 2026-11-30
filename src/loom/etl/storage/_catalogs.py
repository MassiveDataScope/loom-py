"""How each engine names a catalog table and opens it.

A catalog ref is ``schema.table`` or ``catalog.schema.table``. Spark puts a
2-part ref under its route's catalog and reads every other name as written,
in its session's current catalog. Polars opens the table through delta-rs at
``uc://catalog.schema.table`` with the credentials of that catalog: a 3-part
ref is under its first part, a 2-part ref under its route's catalog, else
under ``default`` when it is declared; any other table is refused.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Final

from loom.core.config import ConfigError
from loom.core.model.redaction import RedactedMap
from loom.etl.storage._config import CatalogConnection, StorageEngine
from loom.etl.storage._location import (
    UNITY_CATALOG_SCHEME,
    CatalogLocation,
    PathLocation,
    TableLocation,
)

_DEFAULT_CATALOG: Final = "default"

_UNROUTED_ADVICE: Final = (
    "add a storage.tables entry, set storage.defaults.table_path, "
    "or declare its catalog in storage.catalogs (default for a 'schema.table' ref)"
)


class UnplacedTableError(ConfigError):
    """No route, root or declared catalog places a table for the engine that reads it."""


@dataclass(frozen=True, slots=True)
class _CatalogRef:
    """A catalog table reference: ``schema.table`` or ``catalog.schema.table``.

    Args:
        catalog: The catalog the ref names; empty for a 2-part ref.
        schema_table: ``schema.table``.
    """

    catalog: str
    schema_table: str

    @classmethod
    def parse(cls, ref: str) -> _CatalogRef | None:
        """The ref written as *ref*: 2 or 3 dot-separated names, none empty or padded.

        Returns:
            ``None`` when *ref* has any other shape.
        """
        parts = ref.split(".")
        if len(parts) not in (2, 3) or any(not part or part != part.strip() for part in parts):
            return None
        return cls(parts[0] if len(parts) == 3 else "", f"{parts[-2]}.{parts[-1]}")

    def under(self, catalog: str) -> _CatalogRef:
        """This ref in *catalog*; a ref that names its catalog keeps it.

        Raises:
            ConfigError: The ref names a catalog other than *catalog*.
        """
        if not catalog or self.catalog == catalog:
            return self
        if self.catalog:
            raise ConfigError(
                f"Catalog table '{self}' is in catalog {self.catalog!r}, not {catalog!r}: "
                "drop the route's catalog or make it match."
            )
        return replace(self, catalog=catalog)

    def __str__(self) -> str:
        return f"{self.catalog}.{self.schema_table}" if self.catalog else self.schema_table


@dataclass(frozen=True, slots=True)
class Catalogs:
    """The declared catalogs, which name and open a catalog table for one engine.

    Args:
        connections: ``storage.catalogs``, by key; kept as a read-only copy.
        engine: The engine that reads the table.
    """

    connections: Mapping[str, CatalogConnection]
    engine: StorageEngine

    def __post_init__(self) -> None:
        object.__setattr__(self, "connections", MappingProxyType(dict(self.connections)))

    def route_location(self, ref: str, catalog: str = "") -> TableLocation:
        """The location of a ``storage.tables`` route to catalog table *ref* in *catalog*.

        Raises:
            ConfigError: *ref* is not a catalog ref, names a catalog other than
                *catalog*, or its catalog declares no workspace and token for Polars.
            UnplacedTableError: Polars has no declared catalog to open *ref* in.
        """
        parsed = _CatalogRef.parse(ref)
        if parsed is None:
            raise ConfigError(
                f"Catalog table {ref!r} of storage.tables must be "
                "'schema.table' or 'catalog.schema.table'."
            )
        named = parsed.under(catalog)
        if self.engine is StorageEngine.SPARK:
            return CatalogLocation(str(named))
        declared = self._declared(named)
        if declared is None:
            raise UnplacedTableError(
                f"Polars cannot place table {ref!r}: set the route's catalog "
                f"or declare storage.catalogs.{named.catalog or _DEFAULT_CATALOG}."
            )
        return self._unity_location(declared)

    def unrouted_location(self, ref: str) -> TableLocation:
        """The catalog table of *ref*, which no route or root places.

        Raises:
            ConfigError: The catalog of *ref* declares no workspace and token for Polars.
            UnplacedTableError: Polars has no declared catalog to open *ref* in.
        """
        if self.engine is StorageEngine.SPARK:
            return CatalogLocation(ref)
        parsed = _CatalogRef.parse(ref)
        declared = None if parsed is None else self._declared(parsed)
        if declared is None:
            raise UnplacedTableError(f"Polars cannot place table {ref!r}: {_UNROUTED_ADVICE}.")
        return self._unity_location(declared)

    def _declared(self, named: _CatalogRef) -> _CatalogRef | None:
        """*named* in its declared catalog, ``default`` when it names none.

        Returns:
            ``None`` when that catalog is not declared.
        """
        if not named.catalog and _DEFAULT_CATALOG in self.connections:
            named = named.under(_DEFAULT_CATALOG)
        return named if named.catalog in self.connections else None

    def _unity_location(self, named: _CatalogRef) -> PathLocation:
        """Where Polars opens *named*, of a declared catalog, through Unity Catalog.

        Raises:
            ConfigError: That catalog declares no workspace and token.
        """
        connection = self.connections[named.catalog]
        if connection.workspace is None or connection.token is None:
            raise ConfigError(
                f"Polars reads catalog table '{named}' through Unity Catalog: "
                f"storage.catalogs.{named.catalog} must declare a non-empty workspace and token."
            )
        options = {
            "databricks_workspace_url": connection.workspace.reveal(),
            "databricks_access_token": connection.token.reveal(),
        }
        return PathLocation(f"{UNITY_CATALOG_SCHEME}{named}", RedactedMap(options))


__all__ = ["Catalogs", "UnplacedTableError"]
