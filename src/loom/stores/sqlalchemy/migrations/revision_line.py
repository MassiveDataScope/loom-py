"""One revision line of a store: its version table, its autogenerate filter and its run."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from alembic import context
from alembic.runtime.migration import MigrationContext
from alembic.script import Script, ScriptDirectory
from sqlalchemy import Connection
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.engine import create_store_engine
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig
    from loom.stores.sqlalchemy.alembic import StoreSchema


@dataclass(frozen=True, slots=True)
class RevisionLine:
    """The revisions of one kind that a store's default owner keeps, run through its guard.

    A structure line runs as the owner through the migrator, prepares the
    version tables, closes every revision with the guard's assertion and
    reconciles the audited tables after the last one. A data line runs as a
    declared bypass user once the structure line is at head. Both take the
    schema's lock, after the login is checked, and run one transaction per
    revision. A ``read_only`` guard (``check``) takes no lock.
    """

    guard: SchemaGuard
    kind: RevisionKind

    @classmethod
    def from_store(
        cls, store: StoreSchema, kind: RevisionKind, *, read_only: bool = False
    ) -> RevisionLine:
        """The line of *kind* of ``store``'s default owner.

        Raises:
            ConfigError: When the store declares no scoped or audited table, or a
                declared name is invalid.
        """
        return cls(SchemaGuard.from_store(store, read_only=read_only), kind)

    @property
    def version_table(self) -> str:
        """The table, in the guard's schema, that records the line's applied revisions."""
        names = self.guard.bootstrap.names
        return names.data_version_table if self.kind is RevisionKind.DATA else names.version_table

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
        names = self.guard.bootstrap.names
        if name in (names.version_table, names.data_version_table):
            return False
        return not (reflected and compare_to is None)

    async def run_online(self, database: DatabaseConfig) -> None:
        """Run the Alembic command of this ``env.py`` on one connection to *database*.

        Call it from the environment Alembic is running, which it configures.
        """
        engine = create_store_engine(database, poolclass=NullPool)
        try:
            async with engine.connect() as connection:
                await connection.run_sync(self._run)
        finally:
            await engine.dispose()

    def _run(self, connection: Connection) -> None:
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
        self._require_login(connection)
        session = MigrationSession(
            connection, self.guard.schema, DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT
        )
        with session.timeouts(), self._schema_lock(session), self._prepared_run(session):
            session.commit()
            context.configure(
                connection=connection,
                transaction_per_migration=True,
                version_table=self.version_table,
                version_table_schema=self.guard.schema,
                **self._alembic_options(),
            )
            context.run_migrations()

    def _require_revisions_of_kind(self) -> None:
        is_data = self.kind is RevisionKind.DATA
        for script in context.script.walk_revisions():
            if bool(getattr(script.module, "data_migration", False)) != is_data:
                raise ConfigError(self._misplacement_of(script))

    def _misplacement_of(self, script: Script) -> str:
        if self.kind is RevisionKind.DATA:
            return (
                f"revision {script.revision} lives in the data tree without data_migration = True"
            )
        return (
            f"revision {script.revision} sets data_migration = True but lives in the "
            "structural tree: move it to alembic/data"
        )

    def _require_login(self, connection: Connection) -> None:
        if self.kind is RevisionKind.DATA:
            self.guard.require_bypass(connection)
        else:
            self.guard.require_migrator(connection)

    def _schema_lock(self, session: MigrationSession) -> AbstractContextManager[None]:
        return nullcontext() if self.guard.read_only else session.schema_lock()

    @contextmanager
    def _prepared_run(self, session: MigrationSession) -> Iterator[None]:
        if self.kind is RevisionKind.STRUCTURE:
            with self.guard.guarded_run(session):
                yield
            return
        self._require_structure_head(session.connection)
        yield

    def _require_structure_head(self, connection: Connection) -> None:
        structure = ScriptDirectory(str(Path(context.script.dir).parent))
        heads = set(structure.get_heads())
        applied = set(
            MigrationContext.configure(
                connection,
                opts={
                    "version_table": self.guard.bootstrap.names.version_table,
                    "version_table_schema": self.guard.schema,
                },
            ).get_current_heads()
        )
        if heads != applied:
            raise ConfigError(
                "the structural tree must be at head before data migrations: "
                f"heads {sorted(heads)}, applied {sorted(applied)}"
            )

    def _alembic_options(self) -> Mapping[str, Any]:
        if self.kind is RevisionKind.DATA:
            return {}
        return {
            "target_metadata": self.guard.store.metadata,
            "compare_type": True,
            "include_object": self.include_object,
            **self.guard.alembic_options,
        }
