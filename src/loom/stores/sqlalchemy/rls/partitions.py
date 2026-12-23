"""Create and retire the partitions of a range-partitioned scoped table, through the guard.

Partitions are created ahead of time by the migrator, never by the
application: the guard creates each one, registers it and protects it with
its parent's scopes and privileges in the caller's transaction, and refuses
anyone who is not the schema's owner. Retention detaches a partition after
unprotecting it and may drop it. Names and bounds are derived by
:meth:`~loom.core.model.partition.PartitionRange.from_date_range` and travel as bound
parameters; the guard quotes them.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigError
from loom.core.model.partition import PartitionInterval, PartitionRange
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, GuardTable, validate_timeout

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema


@dataclass(frozen=True, slots=True)
class PartitionRun:
    """One partition command on ``table``: the migrator's checks, the schema lock, the guard call.

    The whole command runs synchronously in one transaction, entered once
    through ``AsyncConnection.run_sync``.
    """

    guard: SchemaGuard
    table: str
    lock_timeout: str

    @classmethod
    async def ensure_range_partitions(
        cls,
        target: str | AsyncConnection,
        schema: StoreSchema,
        model: type | str,
        start: dt.date,
        end: dt.date,
        *,
        interval: PartitionInterval | str = "month",
        lock_timeout: str = DEFAULT_LOCK_TIMEOUT,
    ) -> tuple[str, ...]:
        """Create the partitions of ``model`` covering ``[start, end)`` that do not exist yet.

        ``target`` is the migrator's URL, connected with the store's driver
        arguments and run in its own transaction, or an open connection of the
        migrator, run inside the caller's transaction. Each partition is created,
        registered and protected by the guard in that transaction.

        Returns:
            The names of the partitions created, in order.

        Raises:
            ConfigError: When ``model`` is not a range-partitioned scoped table of
                the application, a name the store declares is invalid, ``target`` is
                a URL the store section does not fit, the connection does not act as
                the schema's owner inside it, the guard predates partition support
                (or the audit log, when the store audits), or one of its event
                triggers is missing or misconfigured.
            ValueError: When ``interval`` is unknown or a partition name is too long.
        """
        scoped = schema.require_partitioned(model)
        partitions = PartitionRange.from_date_range(scoped.name, start, end, interval)
        run = cls.from_store(schema, scoped.name, lock_timeout)
        return await run.on(
            target, lambda connection, table: table.create_partitions(connection, partitions)
        )

    @classmethod
    async def detach_range_partitions(
        cls,
        target: str | AsyncConnection,
        schema: StoreSchema,
        model: type | str,
        start: dt.date,
        end: dt.date,
        *,
        interval: PartitionInterval | str = "month",
        drop: bool = False,
        lock_timeout: str = DEFAULT_LOCK_TIMEOUT,
    ) -> tuple[str, ...]:
        """Detach, and with ``drop`` drop, the partitions of ``model`` covering ``[start, end)``.

        Each partition is unprotected and detached by the guard; a partition that
        no longer exists is skipped. A detached table keeps its rows without
        row-level security and without group grants; only the owner and the
        bypass users reach it.

        Returns:
            The names of the partitions detached, in order.

        Raises:
            ConfigError: As :meth:`ensure_range_partitions`.
            ValueError: As :meth:`ensure_range_partitions`.
        """
        scoped = schema.require_partitioned(model)
        names = [p.name for p in PartitionRange.from_date_range(scoped.name, start, end, interval)]
        run = cls.from_store(schema, scoped.name, lock_timeout)
        return await run.on(
            target, lambda connection, table: table.detach_partitions(connection, names, drop=drop)
        )

    @classmethod
    def from_store(cls, store: StoreSchema, table: str, lock_timeout: str) -> PartitionRun:
        """The command on ``table`` of ``store``, after checking the bootstrap and the timeout.

        Raises:
            ConfigError: When the store has no bootstrap, a name it declares is
                invalid, or ``lock_timeout`` is not a Postgres duration.
        """
        guard = SchemaGuard.from_store(store, purpose=GuardPurpose.PARTITIONS)
        try:
            validate_timeout(lock_timeout)
        except ValueError as exc:
            raise ConfigError(f"partitions: {exc}") from exc
        return cls(guard, table, lock_timeout)

    async def on(
        self,
        target: str | AsyncConnection,
        call: Callable[[Connection, GuardTable], tuple[str, ...]],
    ) -> tuple[str, ...]:
        """Make ``call`` in the caller's transaction, or in one of its own at the URL ``target``.

        Raises:
            ConfigError: When ``target`` is a URL the store section does not
                fit, or the connection is not the migrator on a guard that
                supports partitions.
        """
        if isinstance(target, AsyncConnection):
            return await target.run_sync(self._in_callers_transaction, call)
        database = self.guard.store.database_at(target, source="target")
        async with StoreEngine(database).connect() as connection, connection.begin():
            return await connection.run_sync(self._in_own_transaction, call)

    def _in_callers_transaction(
        self, connection: Connection, call: Callable[[Connection, GuardTable], tuple[str, ...]]
    ) -> tuple[str, ...]:
        self._admit(connection)
        path = self.guard.path
        with path.guard_first(connection):
            return call(connection, path.table(self.table))

    def _in_own_transaction(
        self, connection: Connection, call: Callable[[Connection, GuardTable], tuple[str, ...]]
    ) -> tuple[str, ...]:
        self._admit(connection)
        path = self.guard.path
        path.put_guard_first(connection)
        changed = call(connection, path.table(self.table))
        path.assert_schema(connection)
        return changed

    def _admit(self, connection: Connection) -> None:
        """Take the schema lock and admit the migrator on a guard that manages partitions."""
        self.guard.admit(connection, self.lock_timeout, minimum=GUARD_REVISIONS.partition_revision)
