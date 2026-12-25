"""Which store each routed table goes to."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Self, TypeVar

from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import StoreCatalog, StoreSpec

T = TypeVar("T")

_TABLES_KEY = f"{ConfigSection.STORAGE}.tables"


@dataclass(frozen=True, slots=True)
class TableRouting:
    """The declared store of each table that ``storage.tables`` routes to one.

    Args:
        stores: The store of each routed table, by logical table name.
    """

    stores: Mapping[str, StoreSpec] = field(default_factory=dict)

    @classmethod
    def from_routes(
        cls,
        routes: Mapping[str, str],
        config: ConfigContext | None,
        installed: InstalledEntryPoints,
    ) -> Self:
        """Find the store each route names in the ``stores`` section of *config*.

        No secret is resolved, and without routes *config* is not read.

        Args:
            routes: Store name of each routed table, by logical table name.
            config: Configuration that declares ``stores``.
            installed: The entry points the store plugins resolve from.

        Raises:
            ConfigError: When there are routes and no *config*, a route names an
                undeclared store, or the ``stores`` section does not load.
        """
        if not routes:
            return cls()
        if config is None:
            raise ConfigError(
                f"{_TABLES_KEY} routes {', '.join(sorted(routes))} to a store, and the stores "
                "section comes from the configuration: build the runner with from_yaml(), or "
                "pass config_context="
            )
        catalog = StoreCatalog.from_config(config, installed=installed)
        return cls(
            {
                table: catalog.require(store, purpose=f"the {_TABLES_KEY} route {table!r}")
                for table, store in routes.items()
            }
        )

    @classmethod
    def from_config(cls, config: ConfigContext, installed: InstalledEntryPoints) -> Self:
        """The routing of *config*, read as written so that nothing of ``storage`` resolves.

        Raises:
            ConfigError: As :meth:`from_routes`.
        """
        declared = config.raw(_TABLES_KEY) or ()
        entries = (
            declared.items()
            if isinstance(declared, Mapping)
            else ((entry.get("name"), entry) for entry in declared)
        )
        routes = {str(name): str(entry["store"]) for name, entry in entries if entry.get("store")}
        return cls.from_routes(routes, config, installed)

    def __bool__(self) -> bool:
        return bool(self.stores)

    def store_of(self, table: str) -> StoreSpec | None:
        """The store *table* is routed to, ``None`` for a table of the lake."""
        return self.stores.get(table)

    def built(self, factories: Mapping[str, Callable[[StoreSpec], T]]) -> dict[str, T]:
        """One object per store, built by the factory of its backend and shared by its tables.

        A store whose backend has no factory gives its tables nothing.

        Args:
            factories: The factory of each store backend.

        Returns:
            The object of each routed table, by logical table name.
        """
        stores = {spec.key: spec for spec in self.stores.values() if spec.backend in factories}
        objects = {key: factories[spec.backend](spec) for key, spec in stores.items()}
        return {
            table: objects[spec.key] for table, spec in self.stores.items() if spec.key in objects
        }


__all__ = ["TableRouting"]
