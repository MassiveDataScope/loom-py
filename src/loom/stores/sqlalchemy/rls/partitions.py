"""Create and retire the partitions of a range-partitioned scoped table.

Partitions are created ahead of time by the migrator, never by the
application, in the caller's transaction, and anyone who is not the schema's
owner is refused. With a guard, it creates each one, registers it and protects
it with its parent's scopes and privileges. Without one, each partition is
closed and rows are reached through the parent. Retention detaches a partition
after unprotecting it and may drop it. Names and bounds are derived by
:meth:`~loom.core.model.partition.PartitionRange.from_date_range` and travel as bound
parameters; Postgres quotes them.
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
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, validate_timeout

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema


@dataclass(frozen=True, slots=True)
class PartitionRun:
    """One partition command on ``table``, run by what protects the store's schema.

    The whole command runs synchronously in one transaction, entered once
    through ``AsyncConnection.run_sync``.
    """

    protection: SchemaProtection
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
        migrator, run inside the caller's transaction. Each partition is created in
        that transaction: protected by the guard, or closed on a store without
        one, where the ``read_all`` and ``write_all`` grants are set too.

        Returns:
            The names of the partitions created, in order.

        Raises:
            ConfigError: When ``model`` is not a range-partitioned scoped table of
                the application, a name the store declares is invalid, ``target`` is
                a URL the store section does not fit, the connection does not act as
                the schema's owner inside it, or, with a guard, the guard predates
                partition support (or the audit log, when the store audits), or one
                of its event triggers is missing or misconfigured.
            ValueError: When ``interval`` is unknown or a partition name is too long.
        """
        scoped = schema.require_partitioned(model)
        partitions = PartitionRange.from_date_range(scoped.name, start, end, interval)
        run = cls.from_store(schema, scoped.name, lock_timeout)
        return await run.on(
            target,
            lambda connection: run.protection.create_partitions(connection, run.table, partitions),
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

        Each partition is unprotected and detached; a partition that no longer
        exists is skipped. A detached table keeps its rows without row-level
        security and without group grants; only the owner and the users that
        reach every row (``bypass``, or ``read_all`` and ``write_all``) reach it.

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
            target,
            lambda connection: run.protection.detach_partitions(
                connection, run.table, names, drop=drop
            ),
        )

    @classmethod
    def from_store(cls, store: StoreSchema, table: str, lock_timeout: str) -> PartitionRun:
        """The command on ``table`` of ``store``, after checking the bootstrap and the timeout.

        Raises:
            ConfigError: When the store has no bootstrap, a name it declares is
                invalid, or ``lock_timeout`` is not a Postgres duration.
        """
        protection = store.protection(purpose=GuardPurpose.PARTITIONS)
        try:
            validate_timeout(lock_timeout)
        except ValueError as exc:
            raise ConfigError(f"partitions: {exc}") from exc
        return cls(protection, table, lock_timeout)

    async def on(
        self,
        target: str | AsyncConnection,
        change: Callable[[Connection], tuple[str, ...]],
    ) -> tuple[str, ...]:
        """Make ``change`` in the caller's transaction, or in one of its own at the URL ``target``.

        Raises:
            ConfigError: When ``target`` is a URL the store section does not
                fit, or the protection does not admit the connection.
        """
        if isinstance(target, AsyncConnection):
            return await target.run_sync(self._change, change, is_own_transaction=False)
        database = self.protection.store.database_at(target, source="target")
        async with StoreEngine(database).connect() as connection, connection.begin():
            return await connection.run_sync(self._change, change, is_own_transaction=True)

    def _change(
        self,
        connection: Connection,
        change: Callable[[Connection], tuple[str, ...]],
        *,
        is_own_transaction: bool,
    ) -> tuple[str, ...]:
        with self.protection.partition_change(
            connection, self.lock_timeout, is_own_transaction=is_own_transaction
        ):
            return change(connection)
