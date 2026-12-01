"""Marker and descriptors for tables whose rows are scoped by a column value."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import ClassVar

from loom.core.model.field import Reach
from loom.core.model.privilege import READ_WRITE, Privilege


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


@dataclass(frozen=True, slots=True)
class RegistryDrift:
    """How a guard registry differs from a store's scoped tables; falsy when it does not.

    ``missing`` names the scoped tables the registry lacks, ``extra`` the
    registered tables that stand for no scoped table.
    """

    missing: frozenset[str]
    extra: frozenset[str]

    def __bool__(self) -> bool:
        return bool(self.missing or self.extra)


@dataclass(frozen=True, slots=True, eq=False)
class ScopedTables(Mapping[tuple[str | None, str], ScopedTable]):
    """The scoped tables of one store, read-only and keyed by ``(schema, name)``.

    It equals any mapping that holds the same keys and tables.
    """

    tables: tuple[ScopedTable, ...] = ()
    _by_key: dict[tuple[str | None, str], ScopedTable] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        by_key = {(table.schema, table.name): table for table in self.tables}
        object.__setattr__(self, "_by_key", by_key)

    def __getitem__(self, key: tuple[str | None, str]) -> ScopedTable:
        return self._by_key[key]

    def __iter__(self) -> Iterator[tuple[str | None, str]]:
        return iter(self._by_key)

    def __len__(self) -> int:
        return len(self._by_key)

    @property
    def names(self) -> frozenset[str]:
        """The tables' names, without their schema."""
        return frozenset(table.name for table in self.values())

    def names_granting(self, privilege: Privilege) -> frozenset[str]:
        """The names of the tables whose groups are granted ``privilege``."""
        return frozenset(table.name for table in self.values() if privilege in table.privileges)

    @property
    def declared_scopes(self) -> Mapping[str, bool]:
        """Each scope the tables declare, and whether one of its columns makes it elevable."""
        scopes: dict[str, bool] = {}
        for column in (column for table in self.values() for column in table.scopes):
            scopes[column.scope] = scopes.get(column.scope, False) or column.elevable
        return scopes

    @property
    def elevable_scopes(self) -> frozenset[str]:
        """The scopes the tables declare elevable."""
        return frozenset(scope for scope, elevable in self.declared_scopes.items() if elevable)

    def partitioned(self, name: str) -> ScopedTable | None:
        """The range-partitioned table named ``name``; ``None`` when none is."""
        return next(
            (t for t in self.values() if t.name == name and t.partition_by is not None), None
        )

    def registered_model_tables(self, registered: Mapping[str, str | None]) -> frozenset[str]:
        """The registered tables that stand for a model table.

        ``registered`` maps each table a guard registered to the table it is a
        partition of, or ``None``. A partition of a partitioned table here is
        not in the model and stands for its parent, so it is left out; every
        other registered table is kept.
        """
        partitioned = {t.name for t in self.values() if t.partition_by is not None}
        return frozenset(name for name, parent in registered.items() if parent not in partitioned)

    def registry_drift(self, registered: Mapping[str, str | None]) -> RegistryDrift:
        """How a guard registry differs from these tables.

        ``registered`` is as :meth:`registered_model_tables` takes it: a
        registered partition of a partitioned table here counts as its parent.
        """
        model_tables = self.registered_model_tables(registered)
        return RegistryDrift(missing=self.names - model_tables, extra=model_tables - self.names)
