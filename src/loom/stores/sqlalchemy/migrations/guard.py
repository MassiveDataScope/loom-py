"""The guard of a row-scoped schema, as the migration runners call it.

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

BYPASS_SELF: Final = "SELECT current_user, rolbypassrls FROM pg_roles WHERE rolname = current_user"
PREPARE_VERSION_TABLES: Final = "SELECT prepare_version_tables()"
REGISTERED_TABLES: Final = "SELECT registered_tables()"
PARTITION_PARENTS: Final = (
    "SELECT c.relname, p.relname AS parent FROM pg_inherits i "
    "JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent "
    "JOIN pg_namespace n ON n.oid = p.relnamespace WHERE n.nspname = :schema"
)
_LANDING: Final = text(LANDING)
_BYPASS_SELF: Final = text(BYPASS_SELF)
_PREPARE_VERSION_TABLES: Final = text(PREPARE_VERSION_TABLES)
_REGISTERED_TABLES: Final = text(REGISTERED_TABLES)
_PARTITION_PARENTS: Final = text(PARTITION_PARENTS)
_ASSERT_SCHEMA: Final = text(ASSERT_SCHEMA)
_GUARD_FIRST: Final = text(GUARD_FIRST)


@dataclass(frozen=True, slots=True)
class SchemaGuard:
    """The guard serving ``store``'s schema during one migration run.

    A ``read_only`` run (``check``) prepares nothing, reconciles nothing and
    still asserts every revision.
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
        user, schema = connection.execute(_LANDING).one()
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
        user, bypass = connection.execute(_BYPASS_SELF).one()
        declared = self.bootstrap.database_users.get(str(user))
        if not bypass or declared is None or declared.access != "bypass":
            raise ConfigError(
                f"data migrations run as a declared bypass user; {user!r} is not one: "
                'connect with the URL of a database user declared with access="bypass"'
            )

    @contextmanager
    def around(self, session: MigrationSession) -> Iterator[Mapping[str, Any]]:
        """Prepare the version tables, yield the guard's Alembic options, reconcile on a clean exit.

        The closing reconciliation runs in a transaction of its own, which
        ``session`` commits, and only when the block raised nothing and the run
        is not read-only; a failed run leaves it out.
        """
        connection = session.connection
        if not self.read_only:
            connection.execute(_GUARD_FIRST, {"guard": self.name})
            connection.execute(_PREPARE_VERSION_TABLES)
        yield {
            "process_revision_directives": scope_protection_hook(self.store),
            "on_version_apply": self.close_revision,
            "loom_guard": self.name,
        }
        if not self.read_only:
            session.commit()
            self._reconcile_audit(connection)
            session.commit()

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
        connection.execute(_GUARD_FIRST, {"guard": self.name})
        connection.execute(_ASSERT_SCHEMA)

    async def require_matching_registry(self, connection: AsyncConnection) -> None:
        """Refuse a guard registry that differs from the application's scoped tables.

        A registered partition of a partitioned scoped table counts as its parent.

        Raises:
            ConfigError: Naming the missing and the unexpected tables.
        """
        await connection.execute(_GUARD_FIRST, {"guard": self.name})
        names = [str(row[0]) for row in await connection.execute(_REGISTERED_TABLES)]
        parents = await connection.execute(_PARTITION_PARENTS, {"schema": self.schema})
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

    def _reconcile_audit(self, connection: Connection) -> None:
        self._reconcile_present(connection)
        connection.execute(_ASSERT_SCHEMA)

    def _reconcile_present(self, connection: Connection) -> None:
        """Reconcile the declared audited tables that exist now, in the caller's transaction.

        A declared table no revision has created yet (an autogenerate run on an
        empty schema, or an earlier revision) waits for the revision that does.
        """
        audited = self.store.recording_audit_tables
        connection.execute(_GUARD_FIRST, {"guard": self.name})
        present = present_audited(connection, self.schema, audited)
        reconcile_audited(connection, schema=self.schema, guard=self.name, declared=present)
