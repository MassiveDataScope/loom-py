"""``StoreSchema.upgrade``: every migration group of a store applied, in the order declared.

Each group runs as ``alembic upgrade head`` through its own ``env.py``, so the
lock, the timeouts, the login check and the review are the ones of
:class:`~loom.stores.sqlalchemy.migrations.revision_line.RevisionLine`.
"""

from __future__ import annotations

import asyncio
import traceback
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

import msgspec
from alembic import command
from alembic.script import ScriptDirectory
from alembic.util.exc import CommandError
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.core.model import LoomFrozenStruct
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.alembic import AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.integrity import sqlstate_of
from loom.stores.sqlalchemy.migrations.alembic_env import alembic_config
from loom.stores.sqlalchemy.rls._groups import MigrationGroup, MigrationGroups
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose


class GroupUpgrade(LoomFrozenStruct, frozen=True, kw_only=True, omit_defaults=True):
    """What one run did to a migration group; ``str`` gives its line of text.

    Attributes:
        name: The group's name in ``schema.migrations``.
        before: The revisions its version table recorded before the run, sorted;
            ``None`` when it could not be read.
        after: The ones it records after the run, likewise.
        error: Why the group failed; ``None`` when it did not.
    """

    name: str
    before: tuple[str, ...] | None
    after: tuple[str, ...] | None
    error: str | None = None

    def __str__(self) -> str:
        before, after = (
            "unknown" if held is None else ", ".join(held) or "base"
            for held in (self.before, self.after)
        )
        moved = after if before == after else f"{before} -> {after}"
        if self.error is not None:
            return f"{self.name}: {moved}, failed: {self.error}"
        return f"{self.name}: {moved}{' (nothing to apply)' if before == after else ''}"


class UpgradeReport(LoomFrozenStruct, frozen=True, kw_only=True):
    """The outcome of ``StoreSchema.upgrade``.

    Attributes:
        ok: Whether no group failed.
        groups: The groups run, in order; a failed one is the last.
    """

    ok: bool
    groups: tuple[GroupUpgrade, ...]

    def to_dict(self) -> dict[str, Any]:
        """The report as builtin values; ``error`` is absent from a group that did not fail."""
        document: dict[str, Any] = msgspec.to_builtins(self)
        return document


@dataclass(frozen=True, slots=True)
class _StoreUpgrade:
    """One ``upgrade`` of ``schema`` through the migrator's ``database``."""

    schema: StoreSchema
    database: DatabaseConfig
    namespace: str
    script_locations: Mapping[str, str]
    groups: MigrationGroups

    @classmethod
    def from_store(cls, schema: StoreSchema, url: str) -> Self:
        """The upgrade of ``schema``, refused here when it cannot start.

        Raises:
            ConfigError: As :meth:`StoreSchema.upgrade
                <loom.stores.sqlalchemy.alembic.StoreSchema.upgrade>`.
        """
        entries = schema.database.schema.migrations
        if not entries:
            raise ConfigError(
                f"{schema.path}.schema.migrations declares no tree to upgrade: list the store's "
                "Alembic trees there, one entry for a single tree"
            )
        namespace = schema.require_bootstrap(GuardPurpose.MIGRATIONS).schema
        groups = MigrationGroups.declared_by(schema)
        database = schema.database_at(url, source="migrator_url")
        locations = {entry.name: entry.script_location for entry in entries}
        return cls(schema, database, namespace, locations, groups)

    async def run(self) -> UpgradeReport:
        """Apply the groups in order, stopping at the first that fails."""
        outcomes: list[GroupUpgrade] = []
        for name, script_location in self.script_locations.items():
            outcome = await self._upgraded(name, script_location, self.groups.by_name[name])
            outcomes.append(outcome)
            if outcome.error is not None:
                break
        return UpgradeReport(
            ok=all(outcome.error is None for outcome in outcomes), groups=tuple(outcomes)
        )

    async def _applied(self, group: MigrationGroup) -> tuple[str, ...]:
        async with StoreEngine(self.database).connect() as connection:
            revisions = await connection.run_sync(group.applied, self.namespace)
        return tuple(sorted(revisions))

    async def _upgraded(
        self, name: str, script_location: str, group: MigrationGroup
    ) -> GroupUpgrade:
        config = alembic_config(script_location, self.database.url.reveal())
        config.attributes[AlembicAttribute.STORE_SCHEMA] = self.schema
        tree = Path(ScriptDirectory.from_config(config).dir).resolve()
        before: tuple[str, ...] | None = None
        after: tuple[str, ...] | None = None
        error: str | None = None
        try:
            before = await self._applied(group)
            await asyncio.to_thread(command.upgrade, config, "head")
        except Exception as exc:
            error = self._reason(exc, tree)
        try:
            after = await self._applied(group)
        except Exception as exc:
            error = error or self._reason(exc, tree)
        return GroupUpgrade(name=name, before=before, after=after, error=error)

    @classmethod
    def _reason(cls, error: Exception, tree: Path) -> str:
        """Why a run failed, with no row value.

        Only loom's and Alembic's own messages are repeated. A database error
        gives its SQLSTATE, the driver's exception class and the names the driver
        reports, never its message; any other error gives its class name. Both
        end with the line of the script ``tree``, when they came through it.
        """
        if isinstance(error, ConfigError | CommandError):
            return str(error)
        reason = type(error).__name__
        if isinstance(error, DBAPIError):
            reason = cls._database_reason(error)
        inside = [
            frame
            for frame in traceback.extract_tb(error.__traceback__)
            if Path(frame.filename).resolve().is_relative_to(tree)
        ]
        if not inside:
            return reason
        return f"{reason} at {Path(inside[-1].filename).name}:{inside[-1].lineno}"

    @staticmethod
    def _database_reason(error: DBAPIError) -> str:
        driver = getattr(error.orig, "__cause__", None) or error.orig
        sqlstate = sqlstate_of(error)
        names = (
            (kind, getattr(driver, f"{kind}_name", None))
            for kind in ("schema", "table", "column", "constraint")
        )
        parts = (
            f"SQLSTATE {sqlstate}" if sqlstate else "",
            type(driver).__name__,
            *(f"{kind} {value}" for kind, value in names if value),
        )
        return ", ".join(filter(None, parts))
