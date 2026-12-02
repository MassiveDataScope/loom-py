"""Marker and descriptors for tables whose rows are scoped by a column value."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import ClassVar, get_args

from loom.core.errors import InvalidValue
from loom.core.model.field import Reach
from loom.core.model.privilege import READ_WRITE, Privilege
from loom.core.schema_names import sql_identifier


class RowScoped:
    """Mark a model as row-scoped; adds no column.

    The product names the scope on one of the model's columns with
    ``ColumnField(scope=...)``. A read-only scoped table narrows
    ``__scope_privileges__`` to ``{Privilege.SELECT}``.
    """

    __row_scoped__: ClassVar[bool] = True
    __scope_privileges__: ClassVar[frozenset[Privilege]] = READ_WRITE


@dataclass(frozen=True, slots=True)
class ScopeColumn:
    """One scoped column: which scope, which column, and how far it reaches."""

    scope: str
    column: str
    on: Reach
    elevable: bool

    @property
    def is_boundary(self) -> bool:
        return self.on == "both" and not self.elevable


@dataclass(frozen=True, slots=True)
class ScopedTable:
    """A compiled scoped table: its scopes, the privileges it grants and its partition column.

    ``partition_by`` names the column a range-partitioned table is partitioned
    by, ``None`` for a plain table.
    """

    schema: str | None
    name: str
    scopes: tuple[ScopeColumn, ...]
    privileges: frozenset[Privilege]
    partition_by: str | None = None

    @property
    def boundary(self) -> ScopeColumn:
        return next(scope for scope in self.scopes if scope.is_boundary)

    def scope_documents(self) -> list[dict[str, str | bool]]:
        """The scopes as the guard and the revision files store them, one document each.

        Raises:
            InvalidValue: When a scope column is not a usable SQL identifier or
                a scope's reach is unknown.
        """
        for scope in self.scopes:
            sql_identifier(scope.column)
            if scope.on not in get_args(Reach):
                raise InvalidValue(
                    f"scope {scope.scope!r} has reach {scope.on!r}; "
                    f"expected one of {get_args(Reach)}"
                )
        return [
            {"col": s.column, "scope": s.scope, "on": s.on, "elevable": s.elevable}
            for s in self.scopes
        ]


@dataclass(frozen=True, slots=True, eq=False)
class ScopedTables(Mapping[tuple[str | None, str], ScopedTable]):
    """The scoped tables of one store, read-only and keyed by ``(schema, name)``.

    A table's name alone identifies it: the guard registers tables by name,
    so two tables may not share one. It equals any mapping that holds the
    same keys and tables.

    Raises:
        InvalidValue: When two tables share a name, naming it.
    """

    tables: tuple[ScopedTable, ...] = ()
    _by_key: Mapping[tuple[str | None, str], ScopedTable] = field(init=False, repr=False)
    _by_name: Mapping[str, ScopedTable] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "tables", tuple(self.tables))
        by_name = {table.name: table for table in self.tables}
        if len(by_name) != len(self.tables):
            counts = Counter(table.name for table in self.tables)
            repeated = next(name for name, count in counts.items() if count > 1)
            raise InvalidValue(f"two scoped tables are named {repeated!r}")
        object.__setattr__(self, "_by_name", MappingProxyType(by_name))
        by_key = {(t.schema, t.name): t for t in self.tables}
        object.__setattr__(self, "_by_key", MappingProxyType(by_key))

    def __getitem__(self, key: tuple[str | None, str]) -> ScopedTable:
        return self._by_key[key]

    def __iter__(self) -> Iterator[tuple[str | None, str]]:
        return iter(self._by_key)

    def __len__(self) -> int:
        return len(self._by_key)

    def with_table(self, table: ScopedTable) -> ScopedTables:
        """A copy that holds ``table`` in place of any table of the same key."""
        key = (table.schema, table.name)
        return ScopedTables((*(t for t in self.tables if (t.schema, t.name) != key), table))

    @property
    def by_name(self) -> Mapping[str, ScopedTable]:
        """Each table under its name, without its schema."""
        return self._by_name

    @property
    def names(self) -> frozenset[str]:
        """The tables' names, without their schema."""
        return frozenset(self._by_name)

    def names_granting(self, privilege: Privilege) -> frozenset[str]:
        """The names of the tables whose groups are granted ``privilege``."""
        return frozenset(t.name for t in self.tables if privilege in t.privileges)

    @property
    def declared_scopes(self) -> Mapping[str, bool]:
        """Each scope the tables declare, and whether one of its columns makes it elevable."""
        scopes: dict[str, bool] = {}
        for column in (column for table in self.tables for column in table.scopes):
            scopes[column.scope] = scopes.get(column.scope, False) or column.elevable
        return scopes

    @property
    def elevable_scopes(self) -> frozenset[str]:
        """The scopes the tables declare elevable."""
        return frozenset(scope for scope, elevable in self.declared_scopes.items() if elevable)

    def partitioned(self, name: str) -> ScopedTable | None:
        """The range-partitioned table named ``name``; ``None`` when none is."""
        table = self._by_name.get(name)
        return table if table is not None and table.partition_by is not None else None
