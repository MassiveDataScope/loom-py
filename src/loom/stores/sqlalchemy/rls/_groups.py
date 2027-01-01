"""The migration groups of a store: each one's tables, version table and script tree."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field
from itertools import takewhile
from pathlib import Path
from typing import TYPE_CHECKING, Self

from sqlalchemy import Connection

from loom.core.config import ConfigError
from loom.core.model.introspection import ModelDeclaration

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema


@dataclass(frozen=True, slots=True)
class MigrationGroup:
    """One Alembic tree of a store; ``label`` is how a message names it."""

    label: str
    version_table: str
    heads: frozenset[str]
    tables: frozenset[str] = frozenset()

    @classmethod
    def from_tree(
        cls,
        label: str,
        version_table: str,
        script_location: str,
        tables: frozenset[str] = frozenset(),
    ) -> Self:
        """The group whose script tree is at ``script_location``, read as Alembic reads it.

        Raises:
            ConfigError: Naming ``label`` when the location holds no script tree.
        """
        from alembic.config import Config
        from alembic.script import ScriptDirectory
        from alembic.util.exc import CommandError

        config = Config()
        config.set_main_option("script_location", script_location.replace("%", "%%"))
        try:
            script = ScriptDirectory.from_config(config)
            if not Path(script.env_py_location).is_file():
                raise CommandError("it holds no env.py")
            heads = script.get_heads()
        except (CommandError, ImportError) as exc:
            raise ConfigError(f"{label}: script_location {script_location!r}: {exc}") from exc
        return cls(label, version_table, frozenset(heads), tables)

    def applied(self, connection: Connection, schema: str) -> frozenset[str]:
        """The revisions the version table records."""
        from alembic.runtime.migration import MigrationContext

        options = {"version_table": self.version_table, "version_table_schema": schema}
        context = MigrationContext.configure(connection, opts=options)
        return frozenset(context.get_current_heads())

    def is_at_head(self, connection: Connection, schema: str) -> bool:
        """Whether the database holds every revision of the group."""
        return self.applied(connection, schema) == self.heads


@dataclass(frozen=True, slots=True)
class MigrationGroups:
    """Migration groups of one store by name, in the order declared."""

    by_name: Mapping[str, MigrationGroup] = field(default_factory=dict)

    @classmethod
    def declared_by(cls, store: StoreSchema) -> Self:
        """The groups ``schema.migrations`` of ``store`` declares.

        Raises:
            ConfigError: As :meth:`MigrationGroup.from_tree`.
        """
        entries = store.database.schema.migrations or ()
        if not entries:
            return cls()
        packages = {entry.name: entry.models for entry in entries}
        tables: defaultdict[str | None, set[str]] = defaultdict(set)
        for declared in map(ModelDeclaration, store.models):
            tables[declared.group_among(packages)].add(declared.table_name)
        return cls(
            {
                entry.name: MigrationGroup.from_tree(
                    f"migration group {entry.name}",
                    entry.version_table,
                    entry.script_location,
                    frozenset(tables[entry.name]),
                )
                for entry in entries
            }
        )

    def preceding(self, group: MigrationGroup) -> Self:
        """The groups declared before ``group``."""
        return type(self)(dict(takewhile(lambda item: item[1] != group, self.by_name.items())))

    def judged_tables(
        self,
        connection: Connection,
        schema: str,
        *,
        running: MigrationGroup | None = None,
        at_head: bool = False,
    ) -> frozenset[str] | None:
        """What a schema review judges: ``None``, the whole store, when no group is behind.

        Else the tables of the groups that are not. ``at_head`` answers for the
        ``running`` group in place of its version table.
        """
        groups = self.by_name.values()
        behind = [
            group
            for group in groups
            if not (at_head if group == running else group.is_at_head(connection, schema))
        ]
        if not behind:
            return None
        return frozenset().union(*(group.tables for group in groups if group not in behind))

    def require_at_head(self, connection: Connection, schema: str, *, before: str) -> None:
        """Refuse unless the database holds every revision of each group.

        Raises:
            ConfigError: Naming each group behind, which must be applied ``before``.
        """
        behind: list[str] = []
        for group in self.by_name.values():
            applied = group.applied(connection, schema)
            if applied != group.heads:
                behind.append(
                    f"{group.label} must be at head before {before}: "
                    f"heads {sorted(group.heads)}, applied {sorted(applied)}"
                )
        if behind:
            raise ConfigError("; ".join(behind))
