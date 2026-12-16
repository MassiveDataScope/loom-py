"""The elevation sink the composition builds, over one SQLAlchemy store, and a product."""

from __future__ import annotations

from dataclasses import dataclass, field

from loom.core.authz import AuthzProduct, Permission, RoleCatalog
from loom.core.model.privilege import READ_WRITE
from loom.core.model.scoped import ScopeColumn, ScopedTable, ScopedTables
from loom.core.stores.elevation import ScopedElevationSink
from loom.stores.sqlalchemy.rls import SQLAlchemyStoreElevation
from loom.stores.sqlalchemy.session_manager import SessionManager

MANAGE = Permission("members.manage")


@dataclass
class Product:
    """An authorization product whose ``members.manage`` elevates ``editor``."""

    catalog: RoleCatalog
    elevations: dict[str, Permission] = field(default_factory=lambda: {"editor": MANAGE})
    delegate: Permission = MANAGE


class _Declaring(SQLAlchemyStoreElevation):
    """A store elevation whose tables declare ``elevable``, whatever its metadata holds."""

    def __init__(self, manager: SessionManager, elevable: tuple[str, ...]) -> None:
        super().__init__(manager)
        columns = tuple(ScopeColumn(scope, scope, "write", elevable=True) for scope in elevable)
        self._tables = ScopedTables((ScopedTable(None, "elevable", columns, READ_WRITE),))

    def scoped_tables(self) -> ScopedTables:
        return self._tables


def declaring(manager: SessionManager, *elevable: str) -> SQLAlchemyStoreElevation:
    """``manager``'s store elevation, its tables declaring ``elevable``."""
    return _Declaring(manager, elevable)


def sink_for(
    manager: SessionManager, *elevable: str, product: AuthzProduct | None = None
) -> ScopedElevationSink:
    """The sink of an application whose one store is ``manager``'s, declaring ``elevable``."""
    return ScopedElevationSink({manager.store: declaring(manager, *elevable)}, product)
