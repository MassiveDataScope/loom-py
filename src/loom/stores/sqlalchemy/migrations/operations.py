"""Alembic operations for the guard, so generated revisions carry calls and never SQL.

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

    Each subclass is Alembic's implementation of itself: defining it registers
    :meth:`run` for it. ``minimum_revision`` is the guard revision the call
    needs, ``None`` when any compatible guard serves.
    """

    minimum_revision: ClassVar[int | None] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        Operations.implementation_for(cls)(lambda operations, op: op.run(operations))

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
    """Unprotect a scoped table of the application schema; needs the open hatch."""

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

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("unprotect_scoped_table", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Unprotect the table."""
        path.table(self.table).unprotect(connection)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Unprotect the table."""
        owner.unprotect(connection, self.table)


@Operations.register_operation("grant_table")
class GrantTableOp(GuardOperation):
    """Grant the declared privileges of an unscoped table to the schema's groups."""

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

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("grant_table", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Grant the readers' and the writers' privileges."""
        path.table(self.table).grant(connection, self.readers, self.writers)

    def run_as_owner(self, connection: SyncExecutor, owner: OwnerProtection) -> None:
        """Grant the readers' and the writers' privileges."""
        owner.grant(connection, self.table, self.readers, self.writers)


@Operations.register_operation("ensure_range_partitions")
class EnsureRangePartitionsOp(GuardOperation):
    """Create the missing partitions of a range-partitioned scoped table covering ``[start, end)``.

    The guard creates, registers and protects each partition in the
    revision's transaction; one that already exists is left alone.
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

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("ensure_range_partitions", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Create the partitions covering the range."""
        partitions = PartitionRange.from_date_range(self.table, self.start, self.end, self.interval)
        path.table(self.table).create_partitions(connection, partitions)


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

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("detach_range_partitions", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Detach, and with ``drop`` drop, the partitions covering the range."""
        partitions = PartitionRange.from_date_range(self.table, self.start, self.end, self.interval)
        names = [partition.name for partition in partitions]
        path.table(self.table).detach_partitions(connection, names, drop=self.drop)


@Operations.register_operation("drop_partitions")
class DropPartitionsOp(GuardOperation):
    """Unprotect, detach and drop every partition of a table, before the table is dropped."""

    minimum_revision = GUARD_REVISIONS.partition_revision

    def __init__(self, table: str):
        self.table = table

    @classmethod
    def drop_partitions(cls, operations: Operations, table: str) -> None:
        operations.invoke(cls(table))

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("drop_partitions", self.table)

    def call_guard(self, connection: SyncExecutor, path: GuardSearchPath) -> None:
        """Detach and drop every partition the table has now."""
        table = path.table(self.table)
        table.detach_partitions(connection, table.partition_names(connection), drop=True)


class HandWrittenProtectOp(MigrateOperation):
    """Stop a downgrade where only the developer knows the scopes of the target revision.

    With ``or_grant`` the target revision may also have held the table unscoped.
    """

    def __init__(self, table: str, *, or_grant: bool = False):
        self.table = table
        self.or_grant = or_grant

    def message(self) -> str:
        message = (
            f"the downgrade of {self.table!r} must re-protect it with the scopes of the target "
            f"revision: replace this line with op.protect_scoped_table({self.table!r}, "
            "<scopes>, <privileges>) written by hand"
        )
        if not self.or_grant:
            return message
        return (
            f"{message}, or with op.grant_table({self.table!r}, <readers>, <writers>) "
            "when that revision held it unscoped"
        )

    def to_diff_tuple(self) -> tuple[str, str]:
        return ("hand_written_protect", self.table)


@renderers.dispatch_for(OpenHatchOp)
def _render_open_hatch(context: AutogenContext, _op: OpenHatchOp) -> str:
    context.imports.add(_IMPORT)
    return "op.open_hatch()"


@renderers.dispatch_for(ProtectScopedTableOp)
def _render_protect(context: AutogenContext, op: ProtectScopedTableOp) -> str:
    context.imports.add(_IMPORT)
    return f"op.protect_scoped_table({op.table!r}, {op.scopes!r}, {op.privileges!r})"


@renderers.dispatch_for(UnprotectScopedTableOp)
def _render_unprotect(context: AutogenContext, op: UnprotectScopedTableOp) -> str:
    context.imports.add(_IMPORT)
    return f"op.unprotect_scoped_table({op.table!r})"


@renderers.dispatch_for(GrantTableOp)
def _render_grant(context: AutogenContext, op: GrantTableOp) -> str:
    context.imports.add(_IMPORT)
    return f"op.grant_table({op.table!r}, {op.readers!r}, {op.writers!r})"


@renderers.dispatch_for(EnsureRangePartitionsOp)
def _render_ensure_partitions(context: AutogenContext, op: EnsureRangePartitionsOp) -> str:
    context.imports.add(_IMPORT)
    return (
        f"op.ensure_range_partitions({op.table!r}, {op.start.isoformat()!r}, "
        f"{op.end.isoformat()!r}, interval={str(op.interval)!r})"
    )


@renderers.dispatch_for(DetachRangePartitionsOp)
def _render_detach_partitions(context: AutogenContext, op: DetachRangePartitionsOp) -> str:
    context.imports.add(_IMPORT)
    return (
        f"op.detach_range_partitions({op.table!r}, {op.start.isoformat()!r}, "
        f"{op.end.isoformat()!r}, interval={str(op.interval)!r}, drop={op.drop!r})"
    )


@renderers.dispatch_for(DropPartitionsOp)
def _render_drop_partitions(context: AutogenContext, op: DropPartitionsOp) -> str:
    context.imports.add(_IMPORT)
    return f"op.drop_partitions({op.table!r})"


@renderers.dispatch_for(HandWrittenProtectOp)
def _render_hand_written_protect(_context: AutogenContext, op: HandWrittenProtectOp) -> str:
    return f"raise {NotImplementedError.__name__}({op.message()!r})"
