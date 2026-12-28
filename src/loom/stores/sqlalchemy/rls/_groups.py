"""The migration groups of a store: each one's tables, version table and script tree."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Self

from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from alembic.util.exc import CommandError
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
    def declared_by(cls, store: StoreSchema) -> Mapping[str, Self]:
        """The groups ``schema.migrations`` of ``store`` declares, by name, in its order.

        Raises:
            ConfigError: As :meth:`from_tree`.
        """
        entries = store.database.schema.migrations or ()
        if not entries:
            return {}
        packages = {entry.name: entry.models for entry in entries}
        tables: defaultdict[str | None, set[str]] = defaultdict(set)
        for declared in map(ModelDeclaration, store.models):
            tables[declared.group_among(packages)].add(declared.table_name)
        return {
            entry.name: cls.from_tree(
                f"migration group {entry.name}",
                entry.version_table,
                entry.script_location,
                frozenset(tables[entry.name]),
            )
            for entry in entries
        }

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

    @staticmethod
    def judged_tables(
        groups: Collection[MigrationGroup], behind: Collection[MigrationGroup]
    ) -> frozenset[str] | None:
        """What a schema review judges: ``None``, the whole store, when no group is behind.

        Else the tables of the groups that are not.
        """
        if not behind:
            return None
        return frozenset().union(*(group.tables for group in groups if group not in behind))

    @staticmethod
    def require_at_head(
        groups: Sequence[MigrationGroup], connection: Connection, schema: str, *, before: str
    ) -> None:
        """Refuse unless the database holds every revision of each of ``groups``.

        Raises:
            ConfigError: Naming each group behind, which must be applied ``before``.
        """
        behind: list[str] = []
        for group in groups:
            applied = group.applied(connection, schema)
            if applied != group.heads:
                behind.append(
                    f"{group.label} must be at head before {before}: "
                    f"heads {sorted(group.heads)}, applied {sorted(applied)}"
                )
        if behind:
            raise ConfigError("; ".join(behind))

    def applied(self, connection: Connection, schema: str) -> frozenset[str]:
        """The revisions the version table records."""
        options = {"version_table": self.version_table, "version_table_schema": schema}
        context = MigrationContext.configure(connection, opts=options)
        return frozenset(context.get_current_heads())

    def is_at_head(self, connection: Connection, schema: str) -> bool:
        """Whether the database holds every revision of the group."""
        return self.applied(connection, schema) == self.heads
