"""One revision line of a store: its version table, its autogenerate filter and its run.

A store's default owner keeps one line per :class:`RevisionKind`.
:class:`StructureLine` and :class:`DataLine` hold everything the two kinds do
differently, and :meth:`RevisionLine.from_store` picks one once.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, assert_never

from alembic import context
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import Connection
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.engine import connect_store
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT

if TYPE_CHECKING:
    from loom.core.schema_names import SchemaNames
    from loom.core.stores.database import DatabaseConfig
    from loom.stores.sqlalchemy.alembic import StoreSchema


@dataclass(frozen=True, slots=True)
class RevisionLine(ABC):
    """The revisions of one kind that ``store``'s default owner keeps, run through its guard.

    Both kinds check the login before the schema's lock, hold the lock for the
    run unless it is read-only, and run one transaction per revision.
    """

    store: StoreSchema
    kind: ClassVar[RevisionKind]
    holds_data_revisions: ClassVar[bool]
    misplaced_revision: ClassVar[str]

    @classmethod
    def from_store(cls, store: StoreSchema, kind: RevisionKind) -> RevisionLine:
        """The line of *kind* of ``store``'s default owner."""
        match kind:
            case RevisionKind.STRUCTURE:
                return StructureLine(store)
            case RevisionKind.DATA:
                return DataLine(store)
            case _:
                assert_never(kind)

    @property
    @abstractmethod
    def version_table(self) -> str:
        """The table, in the store's schema, that records the line's applied revisions."""

    def include_object(
        self, obj: Any, name: str | None, type_: str, reflected: bool, compare_to: Any
    ) -> bool:
        """Leave the version tables alone and never autogenerate the drop of an undeclared table.

        Alembic calls it as ``include_object``. A table the database has and
        the models do not may be one discovery missed, or a partition of a
        partitioned scoped table, which the guard creates and the models never
        declare; dropping it is written by hand, or by
        ``op.detach_range_partitions``, never generated.
        """
        del obj
        if type_ != "table":
            return True
        if name in (self._names.version_table, self._names.data_version_table):
            return False
        return not (reflected and compare_to is None)

    async def run_online(self, database: DatabaseConfig, *, read_only: bool = False) -> None:
        """Run the Alembic command of this ``env.py`` on one connection to *database*.

        Call it from the environment Alembic is running, which it configures. A
        ``read_only`` run (``check``) takes no lock and changes nothing.

        Raises:
            ConfigError: Before connecting, when the store declares no scoped or
                audited table or a declared name is invalid.
        """
        guard = self._guard(read_only=read_only)
        async with connect_store(database, poolclass=NullPool) as connection:
            await connection.run_sync(self._run, guard)

    @property
    def _names(self) -> SchemaNames:
        return self.store.require_bootstrap("migrations").names

    def _guard(self, *, read_only: bool) -> SchemaGuard:
        return SchemaGuard.from_store(self.store, read_only=read_only)

    def _run(self, connection: Connection, guard: SchemaGuard) -> None:
        """Run the line's revisions on *connection*.

        The session commits right before ``context.configure``, with no
        statement between them, because Alembic records at configure time
        whether a transaction is open and a run that finds one does not commit
        each revision on its own. The timeouts are registered while the landing
        transaction is still open, so the lock and the version-table
        preparation run in it untouched, and every later transaction, the
        unlock's included, gets them.
        """
        self._require_revisions_of_kind()
        self._require_login(guard, connection)
        session = MigrationSession(
            connection, guard.schema, DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT
        )
        lock = nullcontext() if guard.read_only else session.schema_lock()
        with session.timeouts(), lock, self._prepared_run(guard, session):
            session.commit()
            context.configure(
                connection=connection,
                transaction_per_migration=True,
                version_table=self.version_table,
                version_table_schema=guard.schema,
                **self._alembic_options(guard),
            )
            context.run_migrations()

    def _require_revisions_of_kind(self) -> None:
        for script in context.script.walk_revisions():
            flagged = bool(getattr(script.module, "data_migration", False))
            if flagged != self.holds_data_revisions:
                raise ConfigError(self.misplaced_revision.format(revision=script.revision))

    @abstractmethod
    def _require_login(self, guard: SchemaGuard, connection: Connection) -> None: ...

    @abstractmethod
    def _prepared_run(
        self, guard: SchemaGuard, session: MigrationSession
    ) -> AbstractContextManager[None]: ...

    @abstractmethod
    def _alembic_options(self, guard: SchemaGuard) -> Mapping[str, Any]: ...


@dataclass(frozen=True, slots=True)
class StructureLine(RevisionLine):
    """Schema changes, run as the owner through the migrator.

    The guard prepares the version tables, closes every revision with its
    assertion and, after the last one, reconciles the audited tables.
    """

    kind: ClassVar[RevisionKind] = RevisionKind.STRUCTURE
    holds_data_revisions: ClassVar[bool] = False
    misplaced_revision: ClassVar[str] = (
        "revision {revision} sets data_migration = True but lives in the "
        "structural tree: move it to alembic/data"
    )

    @property
    def version_table(self) -> str:
        """The configured structure version table."""
        return self._names.version_table

    def _require_login(self, guard: SchemaGuard, connection: Connection) -> None:
        guard.require_migrator(connection)

    def _prepared_run(
        self, guard: SchemaGuard, session: MigrationSession
    ) -> AbstractContextManager[None]:
        return guard.guarded_run(session)

    def _alembic_options(self, guard: SchemaGuard) -> Mapping[str, Any]:
        return {
            "target_metadata": self.store.metadata,
            "compare_type": True,
            "include_object": self.include_object,
            **guard.alembic_options,
        }


@dataclass(frozen=True, slots=True)
class DataLine(RevisionLine):
    """Row changes, run as a declared bypass user once the structure line is at head."""

    kind: ClassVar[RevisionKind] = RevisionKind.DATA
    holds_data_revisions: ClassVar[bool] = True
    misplaced_revision: ClassVar[str] = (
        "revision {revision} lives in the data tree without data_migration = True"
    )

    @property
    def version_table(self) -> str:
        """The configured data version table."""
        return self._names.data_version_table

    def _require_login(self, guard: SchemaGuard, connection: Connection) -> None:
        guard.require_bypass(connection)

    @contextmanager
    def _prepared_run(self, guard: SchemaGuard, session: MigrationSession) -> Iterator[None]:
        self._require_structure_head(session.connection, guard.schema)
        yield

    def _alembic_options(self, guard: SchemaGuard) -> Mapping[str, Any]:
        del guard
        return {}

    def _require_structure_head(self, connection: Connection, schema: str) -> None:
        """Refuse unless the structure line, in the parent script directory, is at head."""
        structure = StructureLine(self.store)
        heads = set(ScriptDirectory(str(Path(context.script.dir).parent)).get_heads())
        applied = set(
            MigrationContext.configure(
                connection,
                opts={"version_table": structure.version_table, "version_table_schema": schema},
            ).get_current_heads()
        )
        if heads != applied:
            raise ConfigError(
                "the structural tree must be at head before data migrations: "
                f"heads {sorted(heads)}, applied {sorted(applied)}"
            )
