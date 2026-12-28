"""``StoreSchema.upgrade``: every migration group of a store applied, in the order declared.

Each group runs as ``alembic upgrade head`` through its own ``env.py``, so the
lock, the timeouts, the login check and the review are the ones of
:class:`~loom.stores.sqlalchemy.migrations.revision_line.RevisionLine`.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import msgspec
from alembic import command
from alembic.util.exc import CommandError
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.core.model import LoomFrozenStruct
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.alembic import AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.integrity import sqlstate_of
from loom.stores.sqlalchemy.migrations.alembic_env import alembic_config
from loom.stores.sqlalchemy.rls._groups import MigrationGroup
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose


class GroupUpgrade(LoomFrozenStruct, frozen=True, kw_only=True, omit_defaults=True):
    """What one run did to a migration group; ``str`` gives its line of text.

    Attributes:
        name: The group's name in ``schema.migrations``.
        before: The revisions its version table recorded before the run, sorted.
        after: The ones it records after the run.
        error: Why the group failed; ``None`` when it did not.
    """

    name: str
    before: tuple[str, ...]
    after: tuple[str, ...]
    error: str | None = None

    def __str__(self) -> str:
        before, after = (", ".join(held) or "base" for held in (self.before, self.after))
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
        """The report as JSON values; ``error`` is absent from a group that did not fail."""
        document: dict[str, Any] = msgspec.json.decode(msgspec.json.encode(self))
        return document


@dataclass(frozen=True, slots=True)
class _StoreUpgrade:
    """One ``upgrade`` of ``schema`` through the migrator's ``url``."""

    schema: StoreSchema
    database: DatabaseConfig
    url: str
    namespace: str

    @classmethod
    async def run(cls, url: str, schema: StoreSchema) -> UpgradeReport:
        """As :meth:`StoreSchema.upgrade <loom.stores.sqlalchemy.alembic.StoreSchema.upgrade>`."""
        entries = schema.database.schema.migrations
        if not entries:
            raise ConfigError(
                f"{schema.path}.schema.migrations declares no tree to upgrade: list the store's "
                "Alembic trees there, one entry for a single tree"
            )
        namespace = schema.require_bootstrap(GuardPurpose.MIGRATIONS).schema
        groups = MigrationGroup.declared_by(schema)
        database = schema.database_at(url, source="migrator_url")
        upgrade = cls(schema, database, url, namespace)
        outcomes: list[GroupUpgrade] = []
        for entry in entries:
            outcome = await upgrade._upgraded(entry.name, entry.script_location, groups[entry.name])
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
        before = await self._applied(group)
        config = alembic_config(script_location.replace("%", "%%"), self.url)
        config.attributes[AlembicAttribute.STORE_SCHEMA] = self.schema
        error: str | None = None
        try:
            await asyncio.to_thread(command.upgrade, config, "head")
        except Exception as exc:
            error = self._reason(exc)
        after = await self._applied(group)
        return GroupUpgrade(name=name, before=before, after=after, error=error)

    @staticmethod
    def _reason(error: Exception) -> str:
        """Why a run failed, with no row value.

        Only loom's and Alembic's own messages are repeated whole. A database
        error keeps its SQLSTATE and primary message, never ``DETAIL``, the
        statement or its parameters; any other error keeps its class name.
        """
        match error:
            case ConfigError() | CommandError():
                return str(error)
            case DBAPIError():
                driver = getattr(error.orig, "__cause__", None)
                primary = getattr(driver, "message", None) or type(driver or error.orig).__name__
                return f"SQLSTATE {sqlstate_of(error)}: {primary}"
            case _:
                return type(error).__name__
