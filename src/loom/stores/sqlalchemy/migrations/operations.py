"""Alembic operations for protected tables, so generated revisions carry calls and never SQL.

A revision reads ``op.protect_scoped_table("notes", scopes, privileges)``; the
implementation executes a constant statement with bound parameters. The
schema is the one the runner configured as the version table schema.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, NoReturn, Protocol

from alembic.autogenerate import renderers
from alembic.autogenerate.api import AutogenContext
from alembic.operations import MigrateOperation, Operations

from loom.core.config import ConfigError
from loom.core.model.partition import PartitionInterval, PartitionRange, as_date
from loom.stores.sqlalchemy.rls.catalog import CATALOG, catalog_lines, catalog_parameters
from loom.stores.sqlalchemy.rls.guard_manifest import FUNCTIONS, GUARD_REVISIONS
from loom.stores.sqlalchemy.rls.owner_protection import OwnerProtection
from loom.stores.sqlalchemy.scoped_ddl import (
    GUARD_OPTION,
    OWNER_OPTION,
    GuardProtection,
    GuardSearchPath,
    SyncExecutor,
)

_IMPORT = "import loom.stores.sqlalchemy.migrations.operations"


class _Context(Protocol):
    opts: dict[str, Any]


class GuardOperations(Protocol):
    """The part of Alembic's ``Operations`` a guard operation needs."""

    def get_bind(self) -> SyncExecutor: ...

    def get_context(self) -> _Context: ...


class GuardOperation(MigrateOperation):
    """A migrate operation that makes one call to the guard, with the guard first.

    Each subclass is Alembic's implementation and renderer of itself: defining it
    registers :meth:`run` and :attr:`rendered` for it. ``minimum_revision`` is the
    guard revision the call needs, ``None`` when any compatible guard serves.
    """

    minimum_revision: ClassVar[int | None] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        Operations.implementation_for(cls)(lambda operations, op: op.run(operations))
        renderers.dispatch_for(cls)(lambda context, op: op.rendered_in(context))

    def rendered_in(self, context: AutogenContext) -> str:
        """The call, after importing this module in the revision ``context`` writes."""
        context.imports.add(_IMPORT)
        return self.rendered

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        raise NotImplementedError

    def run(self, operations: GuardOperations) -> None:
        """Make the call with the guard resolved before the application schema.

        On a store without a guard the call is :meth:`run_as_owner`.

        The guard name comes from ``RevisionLine.run_alembic_env``; outside it the operation
        is refused, so a revision can never reach a routine the application
        schema shadows.

        Raises:
            ConfigError: Outside ``RevisionLine.run_alembic_env``, or when the guard is below
                ``minimum_revision``.
        """
        opts = operations.get_context().opts
        if (owner := opts.get(OWNER_OPTION)) is not None:
            self.run_as_owner(operations.get_bind(), owner)
            return
        schema, guard = opts.get("version_table_schema"), opts.get(GUARD_OPTION)
        if not schema or not guard:
            raise ConfigError(
                "guard operations run only through loom's RevisionLine.run_alembic_env"
            )
        path = GuardSearchPath(str(schema), str(guard))
        connection = operations.get_bind()
        if self.minimum_revision is not None:
            rows = connection.execute(CATALOG, catalog_parameters(path.guard, (FUNCTIONS,)))
            GUARD_REVISIONS.require_functions(
                catalog_lines(rows)[FUNCTIONS], path.guard, minimum=self.minimum_revision
            )
        with path.guard_first(connection):
            self.call_guard(connection, path)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Make the operation's own call; the guard is first on ``connection``'s path."""
        raise NotImplementedError

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Make the call as the schema's owner, without a guard.

        Raises:
            ConfigError: When the operation exists only with a guard.
        """
        del connection
        raise ConfigError(
            f"op.{self.to_diff_tuple()[0]} needs schema.guard; {owner.store.path} declares none"
        )

    def to_diff_tuple(self) -> tuple[str, ...]:
        """The operation's name, then what it acts on."""
        raise NotImplementedError


@Operations.register_operation("open_hatch")
class OpenHatchOp(GuardOperation):
    """Open the guard's hatch for the rest of the revision's transaction."""

    @classmethod
    def open_hatch(cls, operations: Operations) -> None:
        operations.invoke(cls())

    def reverse(self) -> OpenHatchOp:
        return OpenHatchOp()

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return "op.open_hatch()"

    def to_diff_tuple(self) -> tuple[str]:
        return ("open_hatch",)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Open the hatch."""
        path.open_hatch(connection)


@Operations.register_operation("protect_scoped_table")
class ProtectScopedTableOp(GuardOperation):
    """Protect a scoped table of the application schema."""

    def __init__(self, table: str, scopes: Sequence[Mapping[str, Any]], privileges: Sequence[str]):
        self.table = table
        self.scopes = list(scopes)
        self.privileges = list(privileges)

    @classmethod
    def protect_scoped_table(
        cls,
        operations: Operations,
        table: str,
        scopes: Sequence[Mapping[str, Any]],
        privileges: Sequence[str],
    ) -> None:
        operations.invoke(cls(table, scopes, privileges))

    def reverse(self) -> UnprotectScopedTableOp:
        return UnprotectScopedTableOp(self.table, self.scopes, self.privileges)

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return f"op.protect_scoped_table({self.table!r}, {self.scopes!r}, {self.privileges!r})"

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("protect_scoped_table", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Protect the table with the revision's scopes and privileges."""
        path.table(self.table).protect(connection, GuardProtection(self.scopes, self.privileges))

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Protect the table with the revision's scopes and privileges."""
        owner.protect(connection, self.table, self.scopes, self.privileges)


@Operations.register_operation("unprotect_scoped_table")
class UnprotectScopedTableOp(GuardOperation):
    """Unprotect a scoped table of the application schema; needs the open hatch.

    Every grant to the groups is revoked; without a guard, every grant but the owner's.
    """

    def __init__(
        self,
        table: str,
        scopes: Sequence[Mapping[str, Any]] = (),
        privileges: Sequence[str] = (),
    ):
        self.table = table
        self.scopes = list(scopes)
        self.privileges = list(privileges)

    @classmethod
    def unprotect_scoped_table(cls, operations: Operations, table: str) -> None:
        operations.invoke(cls(table))

    def reverse(self) -> ProtectScopedTableOp:
        return ProtectScopedTableOp(self.table, self.scopes, self.privileges)

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return f"op.unprotect_scoped_table({self.table!r})"

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("unprotect_scoped_table", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Unprotect the table."""
        path.table(self.table).unprotect(connection)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Unprotect the table and revoke every grant on it but the owner's."""
        owner.unprotect(connection, self.table)


@Operations.register_operation("grant_table")
class GrantTableOp(GuardOperation):
    """Grant an unscoped table's privileges to the schema's groups.

    Without a guard it sets them: what the groups held before is revoked.
    """

    def __init__(self, table: str, readers: Sequence[str], writers: Sequence[str]):
        self.table = table
        self.readers = list(readers)
        self.writers = list(writers)

    @classmethod
    def grant_table(
        cls, operations: Operations, table: str, readers: Sequence[str], writers: Sequence[str]
    ) -> None:
        operations.invoke(cls(table, readers, writers))

    def reverse(self) -> GrantTableOp:
        return GrantTableOp(self.table, (), ())

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return f"op.grant_table({self.table!r}, {self.readers!r}, {self.writers!r})"

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("grant_table", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Grant the readers' and the writers' privileges."""
        path.table(self.table).grant(connection, self.readers, self.writers)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Set the readers' and the writers' grants to exactly these privileges."""
        owner.grant(connection, self.table, self.readers, self.writers)


@Operations.register_operation("ensure_range_partitions")
class EnsureRangePartitionsOp(GuardOperation):
    """Create the missing partitions of a range-partitioned scoped table covering ``[start, end)``.

    Each is created in the revision's transaction, protected by the guard or,
    without one, closed; one that already exists is left alone.
    """

    minimum_revision = GUARD_REVISIONS.partition_revision

    def __init__(
        self,
        table: str,
        start: dt.date | str,
        end: dt.date | str,
        interval: PartitionInterval | str = "month",
    ):
        self.table = table
        self.start = as_date(start)
        self.end = as_date(end)
        self.interval = PartitionInterval.parse(interval)

    @classmethod
    def ensure_range_partitions(
        cls,
        operations: Operations,
        table: str,
        start: dt.date | str,
        end: dt.date | str,
        *,
        interval: PartitionInterval | str = "month",
    ) -> None:
        operations.invoke(cls(table, start, end, interval))

    def reverse(self) -> NoReturn:
        raise ConfigError(
            f"the downgrade of {self.table!r} must detach only the partitions this revision "
            f"created: write op.detach_range_partitions({self.table!r}, <start>, <end>, "
            "interval=..., drop=...) by hand"
        )

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return (
            f"op.ensure_range_partitions({self.table!r}, {self.start.isoformat()!r}, "
            f"{self.end.isoformat()!r}, interval={str(self.interval)!r})"
        )

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("ensure_range_partitions", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Create the partitions covering the range."""
        path.table(self.table).create_partitions(connection, self._partitions)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Create the partitions covering the range, each closed."""
        owner.create_partitions(connection, self.table, self._partitions)

    @property
    def _partitions(self) -> tuple[PartitionRange, ...]:
        return PartitionRange.from_date_range(self.table, self.start, self.end, self.interval)


@Operations.register_operation("detach_range_partitions")
class DetachRangePartitionsOp(GuardOperation):
    """Unprotect and detach, and with ``drop`` drop, the partitions covering ``[start, end)``."""

    minimum_revision = GUARD_REVISIONS.partition_revision

    def __init__(
        self,
        table: str,
        start: dt.date | str,
        end: dt.date | str,
        interval: PartitionInterval | str = "month",
        *,
        drop: bool = False,
    ):
        self.table = table
        self.start = as_date(start)
        self.end = as_date(end)
        self.interval = PartitionInterval.parse(interval)
        self.drop = drop

    @classmethod
    def detach_range_partitions(
        cls,
        operations: Operations,
        table: str,
        start: dt.date | str,
        end: dt.date | str,
        *,
        interval: PartitionInterval | str = "month",
        drop: bool = False,
    ) -> None:
        operations.invoke(cls(table, start, end, interval, drop=drop))

    def reverse(self) -> EnsureRangePartitionsOp:
        return EnsureRangePartitionsOp(self.table, self.start, self.end, self.interval)

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return (
            f"op.detach_range_partitions({self.table!r}, {self.start.isoformat()!r}, "
            f"{self.end.isoformat()!r}, interval={str(self.interval)!r}, drop={self.drop!r})"
        )

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("detach_range_partitions", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Detach, and with ``drop`` drop, the partitions covering the range."""
        path.table(self.table).detach_partitions(connection, self._names, drop=self.drop)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Detach, and with ``drop`` drop, the partitions covering the range."""
        owner.detach_partitions(connection, self.table, self._names, drop=self.drop)

    @property
    def _names(self) -> list[str]:
        partitions = PartitionRange.from_date_range(self.table, self.start, self.end, self.interval)
        return [partition.name for partition in partitions]


@Operations.register_operation("drop_partitions")
class DropPartitionsOp(GuardOperation):
    """Unprotect, detach and drop every partition of a table, before the table is dropped."""

    minimum_revision = GUARD_REVISIONS.partition_revision

    def __init__(self, table: str):
        self.table = table

    @classmethod
    def drop_partitions(cls, operations: Operations, table: str) -> None:
        operations.invoke(cls(table))

    @property
    def rendered(self) -> str:
        """The call a generated revision carries."""
        return f"op.drop_partitions({self.table!r})"

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("drop_partitions", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Detach and drop every partition the table has now."""
        table = path.table(self.table)
        table.detach_partitions(connection, table.partition_names(connection), drop=True)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Detach and drop every partition the table has now."""
        owner.drop_partitions(connection, self.table)


class HandWrittenProtectOp(MigrateOperation):
    """Stop a downgrade where only the developer knows what protected the target revision."""

    def __init__(self, table: str):
        self.table = table

    def message(self) -> str:
        return (
            f"the downgrade of {self.table!r} must re-protect it with the scopes of the target "
            f"revision: replace this line with op.protect_scoped_table({self.table!r}, "
            "<scopes>, <privileges>) written by hand, "
            f"or with op.grant_table({self.table!r}, <readers>, <writers>) "
            "when that revision held it unscoped"
        )

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("hand_written_protect", self.table)


renderers.dispatch_for(HandWrittenProtectOp)(
    lambda _context, op: f"raise {NotImplementedError.__name__}({op.message()!r})"
)
