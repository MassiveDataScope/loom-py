"""The guard of a store's schema, as its revision lines call it.

Every guard call resolves the guard first. The structural tree lands as the
owner on a guard at a known revision, and every revision closes with the
guard's assertion; the data tree runs as a declared bypass user.
"""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.scoped import registered_model_tables
from loom.stores.sqlalchemy.migrations.hook import scope_protection_hook
from loom.stores.sqlalchemy.rls.audit import present_audited, reconcile_audited
from loom.stores.sqlalchemy.rls.guard_manifest import required_guard_revision
from loom.stores.sqlalchemy.rls.integrity import require_guard_revision_sync
from loom.stores.sqlalchemy.scoped_ddl import ASSERT_SCHEMA, GUARD_FIRST, LANDING

if TYPE_CHECKING:
    from alembic.runtime.migration import MigrationContext, MigrationInfo
    from sqlalchemy.ext.asyncio import AsyncConnection

    from loom.stores.sqlalchemy.alembic import StoreSchema
    from loom.stores.sqlalchemy.migrations.session import MigrationSession
    from loom.stores.sqlalchemy.rls.config import BootstrapConfig

GUARD_SQLSTATE: Final = "LG002"
_BYPASS_SELF: Final = "SELECT current_user, rolbypassrls FROM pg_roles WHERE rolname = current_user"
_PREPARE_VERSION_TABLES: Final = "SELECT prepare_version_tables()"
_REGISTERED_TABLES: Final = "SELECT registered_tables()"
_PARTITION_PARENTS: Final = (
    "SELECT c.relname, p.relname AS parent FROM pg_inherits i "
    "JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent "
    "JOIN pg_namespace n ON n.oid = p.relnamespace WHERE n.nspname = :schema"
)


@dataclass(frozen=True, slots=True)
class SchemaGuard:
    """The guard serving ``store``'s schema during one migration run.

    A ``read_only`` run (``check``) prepares nothing, reconciles nothing and
    still asserts every revision. The checks before the lock take the raw
    connection, because no session exists yet; the work inside the lock takes
    the session.
    """

    store: StoreSchema
    bootstrap: BootstrapConfig
    read_only: bool

    @classmethod
    def from_store(cls, store: StoreSchema, *, read_only: bool) -> SchemaGuard:
        """The guard of ``store``, after validating every name its bootstrap declares.

        Raises:
            ConfigError: When the store declares no scoped or audited table, or
                a declared name is invalid, naming the store's section.
        """
        bootstrap = store.require_bootstrap("migrations")
        try:
            return cls(store, bootstrap.validated(), read_only)
        except ValueError as exc:
            raise ConfigError(f"{store.path}.schema: {exc}") from exc

    @property
    def schema(self) -> str:
        """The application schema the guard protects."""
        return self.bootstrap.schema

    @property
    def name(self) -> str:
        """The guard's own schema."""
        return self.bootstrap.names.guard

    def require_migrator(self, connection: Connection) -> None:
        """Refuse a structural run that does not land as the owner on a compatible guard.

        Raises:
            ConfigError: Naming what the migrator found and to run ``apply_bootstrap``,
                or the guard revision that is pending.
        """
        owner = self.bootstrap.roles.owner
        user, schema = connection.execute(text(LANDING)).one()
        if user != owner or schema != self.schema:
            raise ConfigError(
                f"the migrator must act as {owner!r} inside schema {self.schema!r}, "
                f"found {user!r} in {schema!r}: run apply_bootstrap"
            )
        minimum = required_guard_revision(bool(self.store.audited))
        require_guard_revision_sync(connection, self.name, minimum=minimum)

    def require_bypass(self, connection: Connection) -> None:
        """Refuse a data run whose user is not a declared bypass user.

        Raises:
            ConfigError: Naming the user and the declaration it needs.
        """
        user, bypass = connection.execute(text(_BYPASS_SELF)).one()
        declared = self.bootstrap.database_users.get(str(user))
        if not bypass or declared is None or declared.access != "bypass":
            raise ConfigError(
                f"data migrations run as a declared bypass user; {user!r} is not one: "
                'connect with the URL of a database user declared with access="bypass"'
            )

    @property
    def alembic_options(self) -> Mapping[str, Any]:
        """The options the guard adds to ``context.configure``."""
        return {
            "process_revision_directives": scope_protection_hook(self.store),
            "on_version_apply": self.close_revision,
            "loom_guard": self.name,
        }

    @contextmanager
    def guarded_run(self, session: MigrationSession) -> Iterator[None]:
        """Prepare the version tables, run the block, then reconcile the audited tables.

        The closing reconciliation, closed by the guard's assertion, runs in a
        transaction of its own, and only when the block raised nothing. A
        read-only run does neither.
        """
        if self.read_only:
            yield
            return
        connection = session.connection
        self._put_guard_first(connection)
        connection.execute(text(_PREPARE_VERSION_TABLES))
        yield
        with session.own_transaction():
            self._reconcile_present(connection)
            connection.execute(text(ASSERT_SCHEMA))

    def close_revision(
        self,
        ctx: MigrationContext,
        step: MigrationInfo,
        heads: Collection[Any],
        run_args: Mapping[str, Any],
    ) -> None:
        """Audit the tables a revision created, then assert, before the revision commits.

        Alembic calls it as ``on_version_apply``. Each structural revision
        commits on its own: a table it creates gets its audit trigger in the
        same transaction, so no committed state has an audited table without
        one. The run's closing reconciliation still handles markers added or
        removed with no revision.
        """
        del step, heads, run_args
        connection = ctx.connection
        if connection is None:
            return
        if self.store.recording_audit_tables and not self.read_only:
            self._reconcile_present(connection)
        self._put_guard_first(connection)
        connection.execute(text(ASSERT_SCHEMA))

    async def require_matching_registry(self, connection: AsyncConnection) -> None:
        """Refuse a guard registry that differs from the application's scoped tables.

        A registered partition of a partitioned scoped table counts as its parent.

        Raises:
            ConfigError: Naming the missing and the unexpected tables.
        """
        await connection.execute(text(GUARD_FIRST), {"guard": self.name})
        names = [str(row[0]) for row in await connection.execute(text(_REGISTERED_TABLES))]
        parents = await connection.execute(text(_PARTITION_PARENTS), {"schema": self.schema})
        partitions = {str(row.relname): str(row.parent) for row in parents}
        scoped = self.store.scoped.values()
        expected = {table.name for table in scoped}
        registered = registered_model_tables({name: partitions.get(name) for name in names}, scoped)
        if registered != expected:
            missing = sorted(expected - registered)
            extra = sorted(registered - expected)
            raise ConfigError(
                f"registry drift in {self.name}: missing {missing}, unexpected {extra}"
            )

    def _reconcile_present(self, connection: Connection) -> None:
        """Reconcile the declared audited tables that exist now, in the caller's transaction.

        A declared table no revision has created yet (an autogenerate run on an
        empty schema, or an earlier revision) waits for the revision that does.
        """
        audited = self.store.recording_audit_tables
        self._put_guard_first(connection)
        present = present_audited(connection, self.schema, audited)
        reconcile_audited(connection, schema=self.schema, guard=self.name, declared=present)

    def _put_guard_first(self, connection: Connection) -> None:
        connection.execute(text(GUARD_FIRST), {"guard": self.name})
