"""One revision line of a store: its version table, its autogenerate filter and its run.

A store's default owner keeps one line per :class:`RevisionKind`.
:class:`StructureLine` and :class:`DataLine` hold everything the two kinds do
differently, and :meth:`RevisionLine.from_store` picks one once.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Collection, Generator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, assert_never

from alembic import context
from alembic.runtime.migration import MigrationContext, MigrationInfo
from alembic.script import Script, ScriptDirectory
from sqlalchemy import Connection

from loom.core.config import ConfigError
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.alembic import AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.migrations.hook import ScopeProtectionRewriter
from loom.stores.sqlalchemy.migrations.operations import GUARD_OPTION
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.rls.schema_review import SchemaReview
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT

if TYPE_CHECKING:
    from loom.core.schema_names import SchemaNames
    from loom.core.stores.database import DatabaseConfig


@dataclass(frozen=True, slots=True)
class _RevisionMarking:
    """Whether a line's revisions set ``data_migration``, and how one that differs is refused.

    ``refusal`` names the revision through ``{revision}``.
    """

    is_data_migration: bool
    refusal: str

    def require_matching(self, script: Script) -> None:
        """Refuse *script* when its ``data_migration`` flag is not the line's.

        Raises:
            ConfigError: Naming the revision and where it belongs.
        """
        if bool(getattr(script.module, "data_migration", False)) != self.is_data_migration:
            raise ConfigError(self.refusal.format(revision=script.revision))


@dataclass(frozen=True, slots=True)
class RevisionLine(ABC):
    """The revisions of one kind that ``store``'s default owner keeps, run through its guard.

    Both kinds check the login before the schema's lock, hold the lock for the
    run unless it is ``read_only`` (``check``), and run one transaction per
    revision. A read-only run changes nothing.
    """

    store: StoreSchema
    read_only: bool
    revision_marking: ClassVar[_RevisionMarking]

    @classmethod
    def from_store(cls, store: StoreSchema, kind: RevisionKind, *, read_only: bool) -> RevisionLine:
        """The line of *kind* of ``store``'s default owner, read-only for ``check``."""
        match kind:
            case RevisionKind.STRUCTURE:
                return StructureLine(store, read_only)
            case RevisionKind.DATA:
                return DataLine(store, read_only)
            case _:
                assert_never(kind)

    @classmethod
    def run_alembic_env(cls, *, kind: RevisionKind) -> None:
        """Run the Alembic command that loaded this ``env.py`` on the store's line of *kind*.

        A run ``check`` started (``AlembicAttribute.READ_ONLY``) takes no lock and
        changes nothing.

        Raises:
            ConfigError: When the store, its URL or its guard does not allow the run.
            SystemExit: In offline mode, because the guard needs a live connection.
        """
        if context.is_offline_mode():
            raise SystemExit("offline mode is not supported: the guard needs a live connection")
        config = context.config
        schema = StoreSchema.from_alembic_config(config)
        database = schema.migration_database(config)
        read_only = bool(config.attributes.get(AlembicAttribute.READ_ONLY))
        line = cls.from_store(schema, kind, read_only=read_only)
        asyncio.run(line.run_online(database))

    @property
    @abstractmethod
    def version_table(self) -> str:
        """The table, in the store's schema, that records the line's applied revisions."""

    def include_object(
        self, _obj: object, name: str | None, type_: str, reflected: bool, compare_to: object
    ) -> bool:
        """Leave the version tables alone and never autogenerate the drop of an undeclared table.

        Alembic calls it as ``include_object``. A table the database has and
        the models do not may be one discovery missed, or a partition of a
        partitioned scoped table, which the guard creates and the models never
        declare; dropping it is written by hand, or by
        ``op.detach_range_partitions``, never generated.
        """
        if type_ != "table":
            return True
        if name in (self._names.version_table, self._names.data_version_table):
            return False
        return not (reflected and compare_to is None)

    async def run_online(self, database: DatabaseConfig) -> None:
        """Run the Alembic command of this ``env.py`` on one connection to *database*.

        Call it from the environment Alembic is running, which it configures.

        Raises:
            ConfigError: Before connecting, when the store declares no scoped or
                audited table or a declared name is invalid.
        """
        guard = SchemaGuard.from_store(self.store, purpose=GuardPurpose.MIGRATIONS)
        async with StoreEngine(database).connect() as connection:
            await connection.run_sync(self._run, guard)

    @property
    def _names(self) -> SchemaNames:
        return self.store.require_bootstrap(GuardPurpose.MIGRATIONS).names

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
        for script in context.script.walk_revisions():
            self.revision_marking.require_matching(script)
        self._require_login(guard, connection)
        session = MigrationSession(
            connection, guard.schema, DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT
        )
        lock = nullcontext() if self.read_only else session.schema_lock()
        with session.timeouts(), lock, self._configure_options(guard, session) as options:
            session.commit()
            context.configure(
                connection=connection,
                transaction_per_migration=True,
                version_table=self.version_table,
                version_table_schema=guard.schema,
                **options,
            )
            with self._commit_rule(session):
                context.run_migrations()

    def _commit_rule(self, session: MigrationSession) -> AbstractContextManager[None]:
        """What each commit of the revisions must satisfy: nothing, unless a line says."""
        del session
        return nullcontext()

    @abstractmethod
    def _require_login(self, guard: SchemaGuard, connection: Connection) -> None:
        """Refuse, before the lock, a login this line does not run as.

        Raises:
            ConfigError: Naming the login found and the one the line needs.
        """

    @abstractmethod
    def _configure_options(
        self, guard: SchemaGuard, session: MigrationSession
    ) -> AbstractContextManager[Mapping[str, Any]]:
        """Hold the line's work around the run and yield the options ``context.configure`` adds.

        It is entered under the lock, before the commit that precedes
        ``context.configure``; its exit runs after the last revision, and only
        when the run raised nothing does it do any closing work.

        Raises:
            ConfigError: When the line may not run yet.
        """


@dataclass(frozen=True, slots=True)
class StructureLine(RevisionLine):
    """Schema changes, run as the owner through the migrator.

    The guard prepares the version tables, closes every revision with its
    assertion and, after the last one, reconciles the audited tables. A
    read-only run prepares nothing, reconciles nothing and still asserts every
    revision.

    A :class:`~loom.stores.sqlalchemy.rls.schema_review.SchemaReview` follows the
    assertion before each revision commits, and closes an upgrade that ends at
    head. The models describe head, so before it only the catalogue's own rules
    apply.

    An upgrade revision keeps every model table the run started with. A
    revision commits no change without that review, so inside Alembic's
    ``autocommit_block`` only ``CONCURRENTLY`` index statements run, and
    nothing changes before it.
    """

    revision_marking: ClassVar[_RevisionMarking] = _RevisionMarking(
        is_data_migration=False,
        refusal=(
            "revision {revision} sets data_migration = True but lives in the "
            "structural tree: move it to alembic/data"
        ),
    )

    @property
    def version_table(self) -> str:
        """The configured structure version table."""
        return self._names.version_table

    def _require_login(self, guard: SchemaGuard, connection: Connection) -> None:
        guard.require_migrator(connection)

    @contextmanager
    def _configure_options(
        self, guard: SchemaGuard, session: MigrationSession
    ) -> Generator[Mapping[str, Any]]:
        with self.guarded_run(guard, session):
            started = self._starting_tables(guard, session.connection)
            yield {
                "target_metadata": self.store.metadata,
                "compare_type": True,
                "include_object": self.include_object,
                "process_revision_directives": ScopeProtectionRewriter(self.store),
                "on_version_apply": partial(self.close_revision, guard, session, started),
                GUARD_OPTION: guard.name,
            }

    @contextmanager
    def guarded_run(self, guard: SchemaGuard, session: MigrationSession) -> Generator[None]:
        """Prepare the version tables, run the block, then reconcile the audited tables.

        The closing reconciliation, closed by the guard's assertion, runs in a
        transaction of its own, and only when the block raised nothing. A
        read-only run does neither. That transaction also reviews the schema
        when the command moves the database and leaves it at head: not for
        ``revision``, whose models may be ahead of the database.

        Raises:
            ConfigError: When the schema differs from what the models declare.
        """
        if self.read_only:
            yield
            return
        connection = session.connection
        guard.path.put_guard_first(connection)
        guard.path.prepare_version_tables(connection)
        yield
        with session.own_transaction():
            guard.reconcile_present(connection)
            guard.path.assert_schema(connection)
            if "destination_rev" in context.get_context().opts and self._is_at_head(
                context.get_context().get_current_heads()
            ):
                SchemaReview.read(connection, self.store).require_clean()

    def _commit_rule(self, session: MigrationSession) -> AbstractContextManager[None]:
        """Reviewed commits, except in ``stamp --purge``, which runs no revision body.

        It commits the deletion of the version rows before any revision is applied.
        """
        deletes_version_rows = context.get_context().purge
        return nullcontext() if deletes_version_rows else session.reviewed_commits()

    def _starting_tables(self, guard: SchemaGuard, connection: Connection) -> frozenset[str]:
        """The model tables the database holds before the first revision; none if read-only."""
        if self.read_only:
            return frozenset()
        declared = {table.name for table in self.store.metadata.tables.values()}
        return guard.present_tables(connection, declared)

    def _is_at_head(self, applied: Collection[str]) -> bool:
        return set(applied) == set(context.script.get_heads())

    def close_revision(
        self,
        guard: SchemaGuard,
        session: MigrationSession,
        started: frozenset[str],
        ctx: MigrationContext,
        step: MigrationInfo,
        heads: Collection[Any],
        run_args: Mapping[str, Any],
    ) -> None:
        """Audit the tables a revision created, assert and review before the revision commits.

        Alembic calls it as ``on_version_apply``, with the first three arguments bound. Each
        structural revision commits on its own: a table it creates gets its
        audit trigger in the same transaction, so no committed state has an
        audited table without one. The run's closing reconciliation still
        handles markers added or removed with no revision. The review applies
        the models only when an upgrade reaches head with this revision.

        Raises:
            ConfigError: When the schema differs from what it must hold, or an
                upgrade removed a model table that existed when the run started.
        """
        del run_args
        connection = ctx.connection
        if connection is None:
            return
        if step.is_upgrade:
            self._require_kept(guard, connection, step, started)
        if self.store.recording_audit_tables and not self.read_only:
            guard.reconcile_present(connection)
        else:
            guard.path.put_guard_first(connection)
        guard.path.assert_schema(connection)
        at_head = step.is_upgrade and self._is_at_head(heads)
        SchemaReview.read(connection, self.store, at_head=at_head).require_clean()
        session.mark_reviewed()

    def _require_kept(
        self,
        guard: SchemaGuard,
        connection: Connection,
        step: MigrationInfo,
        started: frozenset[str],
    ) -> None:
        """Refuse an upgrade revision that removed a model table the run started with."""
        removed = started - guard.present_tables(connection, started)
        if removed:
            raise ConfigError(
                f"revision {step.up_revision_id} removes tables the models still declare: "
                f"{', '.join(sorted(removed))}; drop and create them in one revision, "
                "or remove them from the models"
            )


@dataclass(frozen=True, slots=True)
class DataLine(RevisionLine):
    """Row changes, run as a declared bypass user once the structure line is at head."""

    revision_marking: ClassVar[_RevisionMarking] = _RevisionMarking(
        is_data_migration=True,
        refusal="revision {revision} lives in the data tree without data_migration = True",
    )

    @property
    def version_table(self) -> str:
        """The configured data version table."""
        return self._names.data_version_table

    def _require_login(self, guard: SchemaGuard, connection: Connection) -> None:
        guard.require_bypass(connection)

    @contextmanager
    def _configure_options(
        self, guard: SchemaGuard, session: MigrationSession
    ) -> Generator[Mapping[str, Any]]:
        self._require_structure_head(session.connection, guard.schema)
        yield {}

    def _require_structure_head(self, connection: Connection, schema: str) -> None:
        """Refuse unless the structure line, in the parent script directory, is at head."""
        heads = set(ScriptDirectory(str(Path(context.script.dir).parent)).get_heads())
        applied = set(
            MigrationContext.configure(
                connection,
                opts={"version_table": self._names.version_table, "version_table_schema": schema},
            ).get_current_heads()
        )
        if heads != applied:
            raise ConfigError(
                "the structural tree must be at head before data migrations: "
                f"heads {sorted(heads)}, applied {sorted(applied)}"
            )
