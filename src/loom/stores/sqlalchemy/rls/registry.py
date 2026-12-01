"""The tables a guard registered, read from its catalogue in one statement.

``verify`` reports how the registry differs from the model and
:class:`~loom.stores.sqlalchemy.migrations.guard.SchemaGuard` refuses it;
both read it here.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.stores.sqlalchemy.scoped_ddl import GUARD_FIRST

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
_GUARD_FIRST: Final = text(GUARD_FIRST)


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
    async def read(cls, connection: AsyncConnection, *, guard: str, schema: str) -> GuardRegistry:
        """Read the registry of the guard ``guard``, which protects ``schema``.

        Puts the guard's schema first on the search path, for the rest of the
        caller's transaction.
        """
        await connection.execute(_GUARD_FIRST, {"guard": guard})
        rows = await connection.execute(_REGISTERED, {"schema": schema})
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

    @property
    def parents(self) -> dict[str, str | None]:
        """Each registered table, mapped to the table it is a partition of or ``None``."""
        return {table.name: table.parent for table in self.tables}
