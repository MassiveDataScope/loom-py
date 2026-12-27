"""One revision line of a store: its version table, its autogenerate filter and its run.

The line runs through the store's :class:`~loom.stores.sqlalchemy.rls.protection.SchemaProtection`:
its guard, or the owner's plain SQL on a store without one.

A store's default owner keeps one line per :class:`RevisionKind`, and a
structural one per group of ``schema.migrations``.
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
from typing import TYPE_CHECKING, Any, ClassVar, Literal, assert_never

from alembic import context
from alembic.runtime.migration import MigrationContext, MigrationInfo
from alembic.script import Script
from sqlalchemy import Connection

from loom.core.config import ConfigError
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.alembic import AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.encrypted import EncryptedText
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.migrations.hook import ScopeProtectionRewriter
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.rls._groups import MigrationGroup
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose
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
    """The revisions of one kind that ``store``'s default owner keeps, run through its protection.

    Both kinds check the login before the schema's lock, hold the lock for the
    run unless it is ``read_only`` (``check``), and run one transaction per
    revision. A read-only run changes nothing.
    """

    store: StoreSchema
    read_only: bool
    groups: tuple[MigrationGroup, ...] = ()
    revision_marking: ClassVar[_RevisionMarking]

    @classmethod
    def from_store(
        cls, store: StoreSchema, kind: RevisionKind, *, read_only: bool, group: str | None = None
    ) -> RevisionLine:
        """The line of *kind* of ``store``'s default owner, read-only for ``check``.

        Raises:
            ConfigError: When a structural line of a store with ``schema.migrations``
                names none of its groups, any other line names one, or a group's
                ``script_location`` holds no script tree.
        """
        declared = MigrationGroup.declared_by(store)
        allowed: Collection[str | None] = (
            declared if kind is RevisionKind.STRUCTURE and declared else (None,)
        )
        if group not in allowed:
            raise ConfigError(
                f"group={group!r} does not fit a {kind.value} run of {store.path}, whose "
                f"schema.migrations declares {', '.join(declared) or 'none'}: a structure "
                "run of declared groups names one, any other run none"
            )
        groups = tuple(declared.values())
        match kind:
            case RevisionKind.STRUCTURE:
                running = None if group is None else declared[group]
                return StructureLine(store, read_only, groups, running)
            case RevisionKind.DATA:
                return DataLine(store, read_only, groups)
            case _:
                assert_never(kind)

    @classmethod
    def run_alembic_env(cls, *, kind: RevisionKind, group: str | None = None) -> None:
        """Run the Alembic command that loaded this ``env.py`` on the store's line of *kind*.

        A run ``check`` started (``AlembicAttribute.READ_ONLY``) takes no lock and
        changes nothing. ``group`` names the ``schema.migrations`` entry a structural
        tree belongs to.

        Raises:
            ConfigError: When the store, its URL or its guard does not allow the run,
                or ``group`` does not fit it.
            SystemExit: In offline mode, because the guard needs a live connection.
        """
        if context.is_offline_mode():
            raise SystemExit("offline mode is not supported: the guard needs a live connection")
        config = context.config
        schema = StoreSchema.from_alembic_config(config)
        database = schema.migration_database(config)
        read_only = bool(config.attributes.get(AlembicAttribute.READ_ONLY))
        line = cls.from_store(schema, kind, read_only=read_only, group=group)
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
        partitioned scoped table, which loom creates, with or without a guard,
        and the models never declare; dropping it is written by hand, or by
        ``op.detach_range_partitions``, never generated.
        """
        if type_ != "table":
            return True
        bootstrap = self.store.require_bootstrap(GuardPurpose.MIGRATIONS)
        if name in (*bootstrap.structure_version_tables, self._names.data_version_table):
            return False
        return not (reflected and compare_to is None)

    async def run_online(self, database: DatabaseConfig) -> None:
        """Run the Alembic command of this ``env.py`` on one connection to *database*.

        Call it from the environment Alembic is running, which it configures.

        Raises:
            ConfigError: Before connecting, as :meth:`StoreSchema.protection
                <loom.stores.sqlalchemy.alembic.StoreSchema.protection>`.
        """
        protection = self.store.protection(purpose=GuardPurpose.MIGRATIONS)
        async with StoreEngine(database).connect() as connection:
            await connection.run_sync(self._run, protection)

    @property
    def _names(self) -> SchemaNames:
        return self.store.require_bootstrap(GuardPurpose.MIGRATIONS).names

    def _run(self, connection: Connection, protection: SchemaProtection) -> None:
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
        self._require_login(protection, connection)
        session = MigrationSession(
            connection,
            protection.schema,
            DEFAULT_LOCK_TIMEOUT,
            DEFAULT_STATEMENT_TIMEOUT,
            refuses_filtered_rows=protection.refuses_filtered_rows,
        )
        lock = nullcontext() if self.read_only else session.schema_lock()
        with session.timeouts(), lock, self._configure_options(protection, session) as options:
            session.commit()
            context.configure(
                connection=connection,
                transaction_per_migration=True,
                version_table=self.version_table,
                version_table_schema=protection.schema,
                **options,
            )
            self._require_order(session, protection.schema)
            with self._commit_rule(session):
                context.run_migrations()

    def _commit_rule(self, session: MigrationSession) -> AbstractContextManager[None]:
        """What each commit of the revisions must satisfy: nothing, unless a line says."""
        del session
        return nullcontext()

    def _require_order(self, session: MigrationSession, schema: str) -> None:
        """Refuse, before any revision runs, a command whose turn it is not: none is, by default.

        Raises:
            ConfigError: Naming what must be applied first.
        """
        del session, schema

    @abstractmethod
    def _require_login(self, protection: SchemaProtection, connection: Connection) -> None:
        """Refuse, before the lock, a login this line does not run as.

        Raises:
            ConfigError: Naming the login found and the one the line needs.
        """

    @abstractmethod
    def _configure_options(
        self, protection: SchemaProtection, session: MigrationSession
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
    revision. Without a guard the owner creates the version tables, and no
    revision may write rows that row-level security would filter.

    A :class:`~loom.stores.sqlalchemy.rls.schema_review.SchemaReview` follows the
    assertion before each revision commits, and closes an upgrade that ends at
    head. The models describe head, so before it only the catalogue's own rules
    apply.

    With ``schema.migrations`` the line is one ``group``'s of ``groups``:
    autogenerate sees its tables alone, a command that moves the database is
    refused while a group declared before it is behind, and the review's model
    rules judge the group's tables at its head and those of each other group at
    head.

    An upgrade revision keeps every model table the run started with. A
    revision commits no change without that review, so inside Alembic's
    ``autocommit_block`` only ``CONCURRENTLY`` index statements run, and
    nothing changes before it.
    """

    group: MigrationGroup | None = None
    revision_marking: ClassVar[_RevisionMarking] = _RevisionMarking(
        is_data_migration=False,
        refusal=(
            "revision {revision} sets data_migration = True but lives in the "
            "structural tree: move it to alembic/data"
        ),
    )

    @property
    def version_table(self) -> str:
        """The configured structure version table, the group's with ``schema.migrations``."""
        return self._names.version_table if self.group is None else self.group.version_table

    def include_object(
        self, _obj: object, name: str | None, type_: str, reflected: bool, compare_to: object
    ) -> bool:
        """As :meth:`RevisionLine.include_object`, leaving other groups' tables alone too.

        The base is called by name: ``slots=True`` rebuilds the class, which breaks
        a bare ``super()``.
        """
        if not RevisionLine.include_object(self, _obj, name, type_, reflected, compare_to):
            return False
        return type_ != "table" or self.group is None or name in self.group.tables

    def _require_order(self, session: MigrationSession, schema: str) -> None:
        if self.group is None or "destination_rev" not in context.get_context().opts:
            return
        earlier = self.groups[: self.groups.index(self.group)]
        MigrationGroup.require_at_head(earlier, session.connection, schema, before=self.group.label)
        session.commit()

    def _require_login(self, protection: SchemaProtection, connection: Connection) -> None:
        protection.require_migrator(connection)

    @contextmanager
    def _configure_options(
        self, protection: SchemaProtection, session: MigrationSession
    ) -> Generator[Mapping[str, Any]]:
        with self.guarded_run(protection, session):
            started = self._starting_tables(protection, session.connection)
            yield {
                "target_metadata": self.store.metadata,
                "compare_type": True,
                "include_object": self.include_object,
                "render_item": self.render_item,
                "process_revision_directives": self._revision_rewriter(),
                "on_version_apply": partial(self.close_revision, protection, session, started),
                **protection.operation_options(),
            }

    @contextmanager
    def guarded_run(
        self, protection: SchemaProtection, session: MigrationSession
    ) -> Generator[None]:
        """Prepare the version tables, run the block, then close the run.

        The protection's closing work (the guard's reconciliation and assertion, or
        the owner's grants to the all-rows users) runs in a transaction of its own,
        and only when the block raised nothing. A read-only run does neither. That
        transaction also reviews the schema when the command moves the database and
        leaves it at head: not for ``revision``, whose models may be ahead of the
        database.

        Raises:
            ConfigError: When the schema differs from what the models declare.
        """
        if self.read_only:
            yield
            return
        connection = session.connection
        protection.prepare_run(connection)
        yield
        with session.own_transaction():
            is_moving = "destination_rev" in context.get_context().opts
            protection.close_run(connection, is_moving=is_moving)
            if is_moving:
                at_head = self._is_at_head(context.get_context().get_current_heads())
                judged = self._judged(connection, protection.schema, at_head=at_head)
                if judged is None or judged:
                    SchemaReview.read(connection, self.store, judged=judged).require_clean()

    def _commit_rule(self, session: MigrationSession) -> AbstractContextManager[None]:
        """Reviewed commits, except in ``stamp --purge``, which runs no revision body.

        It commits the deletion of the version rows before any revision is applied.
        """
        deletes_version_rows = context.get_context().purge
        return nullcontext() if deletes_version_rows else session.reviewed_commits()

    @staticmethod
    def render_item(type_: str, obj: object, _context: object) -> str | Literal[False]:
        """Write an encrypted column as ``sa.LargeBinary()``; Alembic renders the rest."""
        if type_ == "type" and isinstance(obj, EncryptedText):
            return "sa.LargeBinary()"
        return False

    def _revision_rewriter(self) -> ScopeProtectionRewriter | None:
        """What protects a generated revision; none when ``check`` reviews an owner's schema.

        Its operations would replace the review's findings, which say what differs.
        """
        if self.read_only and self.store.is_protected_by_owner:
            return None
        tables = None if self.group is None else self.group.tables
        return ScopeProtectionRewriter(self.store, tables=tables)

    def _starting_tables(
        self, protection: SchemaProtection, connection: Connection
    ) -> frozenset[str]:
        """The model tables the database holds before the first revision; none if read-only."""
        if self.read_only:
            return frozenset()
        declared = {table.name for table in self.store.metadata.tables.values()}
        return protection.present_tables(connection, declared)

    def _is_at_head(self, applied: Collection[str]) -> bool:
        return set(applied) == set(context.script.get_heads())

    def _judged(
        self, connection: Connection, schema: str, *, at_head: bool
    ) -> frozenset[str] | None:
        """What the review judges, as :meth:`SchemaReview.read` takes it.

        ``at_head`` says the running tree is at head.
        """
        if self.group is None:
            return None if at_head else frozenset()
        behind = [
            group
            for group in self.groups
            if not (at_head if group == self.group else group.is_at_head(connection, schema))
        ]
        return MigrationGroup.judged_tables(self.groups, behind)

    def close_revision(
        self,
        protection: SchemaProtection,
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
        the models of the running tree only when an upgrade reaches head with this
        revision, and those of each other group that is at head.

        Raises:
            ConfigError: When the schema differs from what it must hold, or an
                upgrade removed a model table that existed when the run started.
        """
        del run_args
        connection = ctx.connection
        if connection is None:
            return
        if step.is_upgrade:
            self._require_kept(protection, connection, step, started)
        is_recording = bool(self.store.recording_audit_tables) and not self.read_only
        protection.close_revision(
            connection, revision=str(step.up_revision_id), is_recording=is_recording
        )
        at_head = step.is_upgrade and self._is_at_head(heads)
        judged = self._judged(connection, protection.schema, at_head=at_head)
        SchemaReview.read(connection, self.store, judged=judged).require_clean()
        session.mark_reviewed()

    def _require_kept(
        self,
        protection: SchemaProtection,
        connection: Connection,
        step: MigrationInfo,
        started: frozenset[str],
    ) -> None:
        """Refuse an upgrade revision that removed a model table the run started with."""
        removed = started - protection.present_tables(connection, started)
        if removed:
            raise ConfigError(
                f"revision {step.up_revision_id} removes tables the models still declare: "
                f"{', '.join(sorted(removed))}; drop and create them in one revision, "
                "or remove them from the models"
            )


@dataclass(frozen=True, slots=True)
class DataLine(RevisionLine):
    """Row changes, run as a declared user that reaches every row, once structure is at head.

    With ``schema.migrations`` that is every group.

    That is a ``bypass`` user with a guard, and a ``write_all`` user without one.
    """

    revision_marking: ClassVar[_RevisionMarking] = _RevisionMarking(
        is_data_migration=True,
        refusal="revision {revision} lives in the data tree without data_migration = True",
    )

    @property
    def version_table(self) -> str:
        """The configured data version table."""
        return self._names.data_version_table

    def _require_login(self, protection: SchemaProtection, connection: Connection) -> None:
        protection.require_data_user(connection)

    @contextmanager
    def _configure_options(
        self, protection: SchemaProtection, session: MigrationSession
    ) -> Generator[Mapping[str, Any]]:
        self._require_structure_head(session.connection, protection.schema)
        yield {}

    def _require_structure_head(self, connection: Connection, schema: str) -> None:
        """Refuse unless every structure tree is at head.

        Without ``schema.migrations`` it is the parent script directory.
        """
        groups = self.groups or (
            MigrationGroup.from_tree(
                "the structural tree",
                self._names.version_table,
                str(Path(context.script.dir).parent),
            ),
        )
        MigrationGroup.require_at_head(groups, connection, schema, before="data migrations")
