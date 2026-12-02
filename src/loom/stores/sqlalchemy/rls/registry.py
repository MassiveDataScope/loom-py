"""The tables a guard registered, and how they differ from a store's scoped tables.

``verify`` reports the drift and
:class:`~loom.stores.sqlalchemy.rls.schema_guard.SchemaGuard` refuses it;
both read the registry here, in one statement.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from sqlalchemy import text

from loom.core.model.scoped import ScopedTables
from loom.stores.sqlalchemy.scoped_ddl import SyncExecutor

REGISTERED: Final = (
    "SELECT c.relname, p.relname AS parent, "
    "t.scopes = pt.scopes AND t.privileges = pt.privileges AS as_parent "
    "FROM scoped_table t JOIN pg_class c ON c.oid = t.rel "
    "LEFT JOIN pg_inherits i ON i.inhrelid = c.oid "
    "LEFT JOIN (pg_class p JOIN pg_namespace n ON n.oid = p.relnamespace AND n.nspname = :schema) "
    "ON p.oid = i.inhparent "
    "LEFT JOIN scoped_table pt ON pt.rel = p.oid"
)
_REGISTERED: Final = text(REGISTERED)


@dataclass(frozen=True, slots=True)
class RegistryDrift:
    """The scoped tables a registry should hold, and the model tables it holds.

    Falsy when the two agree.
    """

    expected: frozenset[str]
    registered: frozenset[str]

    @property
    def missing(self) -> frozenset[str]:
        """The scoped tables the registry lacks."""
        return self.expected - self.registered

    @property
    def extra(self) -> frozenset[str]:
        """The registered tables that stand for no scoped table."""
        return self.registered - self.expected

    def __bool__(self) -> bool:
        return self.expected != self.registered


@dataclass(frozen=True, slots=True)
class RegisteredTable:
    """One table the guard registered.

    ``parent`` names the table of the application schema it is a partition
    of, ``None`` when it is none's; ``as_parent`` is true when it is registered
    with that parent's scopes and privileges.
    """

    name: str
    parent: str | None
    as_parent: bool


@dataclass(frozen=True, slots=True)
class GuardRegistry:
    """The tables a guard registered, as its catalogue holds them now."""

    tables: tuple[RegisteredTable, ...]

    @classmethod
    def read(cls, connection: SyncExecutor, *, schema: str) -> GuardRegistry:
        """Read the registry of the guard that protects ``schema``.

        The caller has put the guard's schema first on the search path; async
        callers enter through ``AsyncConnection.run_sync``.
        """
        rows = connection.execute(_REGISTERED, {"schema": schema})
        return cls(
            tuple(
                RegisteredTable(
                    str(row.relname),
                    None if row.parent is None else str(row.parent),
                    bool(row.as_parent),
                )
                for row in rows
            )
        )

    def drift(self, scoped: ScopedTables) -> RegistryDrift:
        """How this registry differs from ``scoped``.

        A registered partition of a partitioned table of ``scoped`` is not in
        the model and stands for its parent, so it is left out; every other
        registered table counts as itself.
        """
        registered = frozenset(
            table.name
            for table in self.tables
            if table.parent is None or scoped.partitioned(table.parent) is None
        )
        return RegistryDrift(expected=scoped.names, registered=registered)
