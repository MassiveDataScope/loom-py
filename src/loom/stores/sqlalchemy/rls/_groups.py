"""The migration groups of a store: each one's tables, version table and script tree."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Self

from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import Connection

from loom.core.model.introspection import ModelDeclaration

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema

GROUP_TABLES_OPTION: Final = "loom_group_tables"
"""The ``context.configure`` option that holds the running group's tables."""


@dataclass(frozen=True, slots=True)
class MigrationGroup:
    """One Alembic tree of a store.

    ``name`` is ``None`` for the only tree of a store without ``schema.migrations``.
    """

    name: str | None
    version_table: str
    script_location: str
    tables: frozenset[str]

    @classmethod
    def declared_by(cls, store: StoreSchema) -> Mapping[str, Self]:
        """The groups ``schema.migrations`` of ``store`` declares, by name, in its order."""
        entries = store.database.schema.migrations or ()
        packages = {entry.name: entry.models for entry in entries}
        declarations = [ModelDeclaration(model) for model in store.models]
        return {
            entry.name: cls(
                entry.name,
                entry.version_table,
                entry.script_location,
                frozenset(
                    declared.table_name
                    for declared in declarations
                    if declared.group_among(packages) == entry.name
                ),
            )
            for entry in entries
        }

    @staticmethod
    def tables_of(groups: Iterable[MigrationGroup]) -> frozenset[str]:
        """The tables of all ``groups``."""
        return frozenset().union(*(group.tables for group in groups))

    @property
    def label(self) -> str:
        """How a message names the group's tree."""
        return "the structural tree" if self.name is None else f"migration group {self.name}"

    def heads(self) -> set[str]:
        """The head revisions of the script tree, its location read as Alembic reads it."""
        config = Config()
        config.set_main_option("script_location", self.script_location.replace("%", "%%"))
        return set(ScriptDirectory.from_config(config).get_heads())

    def applied(self, connection: Connection, schema: str) -> set[str]:
        """The revisions the version table records."""
        options = {"version_table": self.version_table, "version_table_schema": schema}
        return set(MigrationContext.configure(connection, opts=options).get_current_heads())

    def is_at_head(self, connection: Connection, schema: str) -> bool:
        """Whether the database holds every revision of the group."""
        return self.applied(connection, schema) == self.heads()
