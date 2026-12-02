"""The guard of a store's schema, as the migrator calls it.

Every guard call resolves the guard first. The migrator acts as the owner
inside the schema on a guard at a compatible revision whose event triggers are
in place: migrations, partitions and ``create_schema`` all refuse anything
else with the same rule. Migrations close every revision with the guard's
assertion; the data tree runs as a declared bypass user.
"""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.audited import AuditedTables
from loom.core.schema_names import schema_identifier, sql_identifier
from loom.stores.sqlalchemy.rls.audit import AUDIT_HORIZON_MONTHS, ENSURE_AUDIT_PARTITIONS
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from loom.stores.sqlalchemy.rls.integrity import AUDIT_SUPPORTED, require_installed_revision
from loom.stores.sqlalchemy.rls.registry import GuardRegistry
from loom.stores.sqlalchemy.scoped_ddl import (
    GUARD_PATH,
    LANDING,
    LOCK_TIMEOUT,
    MISSING_EVENT_TRIGGERS,
    SCHEMA_LOCK,
    GuardSearchPath,
)

if TYPE_CHECKING:
    from alembic.runtime.migration import MigrationContext, MigrationInfo

    from loom.stores.sqlalchemy.alembic import StoreSchema
    from loom.stores.sqlalchemy.migrations.session import MigrationSession
    from loom.stores.sqlalchemy.rls.config import BootstrapConfig

GUARD_SQLSTATE: Final = "LG002"
PREPARE_AUDIT_LOG: Final = "SELECT prepare_audit_log()"
PROTECT_AUDITED: Final = (
    "SELECT protect_audited_table(to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)), "
    "CAST(:excluded AS text[]))"
)
UNPROTECT_AUDITED: Final = "SELECT unprotect_audited_table(CAST(:rel AS regclass))"
REGISTERED_AUDITED: Final = (
    "SELECT c.relname, a.rel::text FROM audited_table a "
    "JOIN pg_class c ON c.oid = a.rel JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema"
)
PRESENT_TABLES: Final = (
    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') "
    "AND c.relname = ANY(CAST(:names AS text[]))"
)
AUDIT_LOG_EXISTS: Final = "SELECT to_regclass(quote_ident(:schema) || '.audit_log') IS NOT NULL"
_BYPASS_SELF: Final = "SELECT current_user, rolbypassrls FROM pg_roles WHERE rolname = current_user"
_LANDING: Final = text(LANDING)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_SCHEMA_LOCK: Final = text(SCHEMA_LOCK)
_MISSING_EVENT_TRIGGERS: Final = text(MISSING_EVENT_TRIGGERS)
_PREPARE_AUDIT_LOG: Final = text(PREPARE_AUDIT_LOG)
_PROTECT_AUDITED: Final = text(PROTECT_AUDITED)
_UNPROTECT_AUDITED: Final = text(UNPROTECT_AUDITED)
_REGISTERED_AUDITED: Final = text(REGISTERED_AUDITED)
_AUDIT_SUPPORTED: Final = text(AUDIT_SUPPORTED)
_PRESENT_TABLES: Final = text(PRESENT_TABLES)
_AUDIT_LOG_EXISTS: Final = text(AUDIT_LOG_EXISTS)
_ENSURE_AUDIT_PARTITIONS: Final = text(ENSURE_AUDIT_PARTITIONS)


@dataclass(frozen=True, slots=True)
class SchemaGuard:
    """The guard serving ``store``'s schema for one run of the migrator.

    A ``read_only`` run (``check``) prepares nothing, reconciles nothing and
    still asserts every revision.
    """

    store: StoreSchema
    bootstrap: BootstrapConfig
    read_only: bool = False

    @classmethod
    def from_store(
        cls, store: StoreSchema, *, purpose: str = "migrations", read_only: bool = False
    ) -> SchemaGuard:
        """The guard of ``store``, after validating every name its bootstrap declares.

        ``purpose`` names the command in the refusal of a store with no guard.

        Raises:
            ConfigError: When the store declares no scoped or audited table, or
                a declared name is invalid, naming the store's section.
        """
        bootstrap = store.require_bootstrap(purpose)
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

    @property
    def path(self) -> GuardSearchPath:
        """The search path the guard's calls run under."""
        return GuardSearchPath.from_bootstrap(self.bootstrap)

    def lock_schema(self, connection: Connection, lock_timeout: str) -> None:
        """Take the schema's transaction lock, waiting at most ``lock_timeout`` for it."""
        connection.execute(_LOCK_TIMEOUT, {"lock": lock_timeout})
        connection.execute(_SCHEMA_LOCK, {"schema": self.schema})

    def require_migrator(self, connection: Connection, *, minimum: int | None = None) -> None:
        """Refuse a connection that does not act as the owner inside the schema on a usable guard.

        A usable guard is at ``minimum`` or later, raised to the audit log's
        revision when the store audits, and has both its event triggers.

        Raises:
            ConfigError: Naming what the migrator found and to run ``apply_bootstrap``,
                the guard revision that is pending, or the missing event triggers.
        """
        owner = self.bootstrap.roles.owner
        user, landed = connection.execute(_LANDING).one()
        if user != owner or landed != self.schema:
            raise ConfigError(
                f"the migrator must act as {owner!r} inside schema {self.schema!r}, "
                f"found {user!r} in {landed!r}: run apply_bootstrap"
            )
        needed = GUARD_REVISIONS.required_for(bool(self.store.audited), minimum=minimum)
        require_installed_revision(connection, self.name, minimum=needed)
        rows = connection.execute(_MISSING_EVENT_TRIGGERS, {"guard": self.name})
        missing = sorted(str(row[0]) for row in rows)
        if missing:
            raise ConfigError(
                f"the guard of schema {self.schema!r} has missing or disabled event triggers "
                f"{missing}: run apply_bootstrap again"
            )

    def create_tables(self, connection: Connection, lock_timeout: str) -> None:
        """Create the store's tables as the migrator, each protected in the caller's transaction.

        The schema's lock is taken first and the migrator checked before any
        guard call. The listeners registered at compile time open the hatch and
        call the guard, guard first, for every scoped table; the audited tables
        are then reconciled and the guard's assertion closes the work.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """
        self.lock_schema(connection, lock_timeout)
        self.require_migrator(connection)
        path = self.path
        connection.info[GUARD_PATH] = path
        try:
            self.store.metadata.create_all(connection)
        finally:
            connection.info.pop(GUARD_PATH, None)
        path.put_guard_first(connection)
        self.reconcile_audited(connection, self.store.recording_audit_tables)
        path.assert_schema(connection)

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
        return {"on_version_apply": self.close_revision, "loom_guard": self.name}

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
        self.path.put_guard_first(connection)
        self.path.prepare_version_tables(connection)
        yield
        with session.own_transaction():
            self._reconcile_present(connection)
            self.path.assert_schema(connection)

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
        self.path.put_guard_first(connection)
        self.path.assert_schema(connection)

    def require_matching_registry(self, connection: Connection) -> None:
        """Refuse a guard registry that differs from the application's scoped tables.

        A registered partition of a partitioned scoped table counts as its parent.

        Raises:
            ConfigError: Naming the missing and the unexpected tables.
        """
        self.path.put_guard_first(connection)
        drift = GuardRegistry.read(connection, schema=self.schema).drift(self.store.scoped)
        if drift:
            raise ConfigError(
                f"registry drift in {self.name}: "
                f"missing {sorted(drift.missing)}, unexpected {sorted(drift.extra)}"
            )

    def reconcile_audited(self, connection: Connection, declared: AuditedTables) -> None:
        """Bring the guard's audited tables and the log's partitions in line with ``declared``.

        The connection acts as the schema's owner with the guard first on its
        path; everything runs in the caller's transaction, so the guard's
        assertion at commit sees the final state. It prepares the audit log
        when a table is audited, protects every declared table with its current
        exclusions, stops auditing a registered table ``declared`` leaves out,
        and covers the next ``AUDIT_HORIZON_MONTHS`` months with partitions.
        On a guard that predates the audit log and with nothing to audit,
        nothing is done.

        Args:
            connection: The migrator's connection, inside the deploy transaction.
            declared: The tables that record rows (``StoreSchema.recording_audit_tables``);
                empty stops auditing every registered table.
        """
        schema = schema_identifier(self.schema)
        if not declared and not connection.execute(_AUDIT_SUPPORTED, {"guard": self.name}).scalar():
            return
        if declared:
            connection.execute(_PREPARE_AUDIT_LOG)
        rows = connection.execute(_REGISTERED_AUDITED, {"schema": schema})
        registered = {str(name): str(rel) for name, rel in rows}
        for (_, name), table in sorted(declared.items(), key=lambda item: item[0][1]):
            excluded = sorted(table.excluded)
            connection.execute(
                _PROTECT_AUDITED,
                {"schema": schema, "table": sql_identifier(name), "excluded": excluded},
            )
        for name in sorted(set(registered) - {name for _, name in declared}):
            connection.execute(_UNPROTECT_AUDITED, {"rel": registered[name]})
        if connection.execute(_AUDIT_LOG_EXISTS, {"schema": schema}).scalar():
            connection.execute(_ENSURE_AUDIT_PARTITIONS, {"months": AUDIT_HORIZON_MONTHS})

    def _reconcile_present(self, connection: Connection) -> None:
        """Reconcile the declared audited tables that exist now, in the caller's transaction.

        A declared table no revision has created yet (an autogenerate run on an
        empty schema, or an earlier revision) waits for the revision that does.
        """
        declared = self.store.recording_audit_tables
        self.path.put_guard_first(connection)
        self.reconcile_audited(connection, self._present(connection, declared))

    def _present(self, connection: Connection, declared: AuditedTables) -> AuditedTables:
        """The ``declared`` tables that exist in the schema now."""
        if not declared:
            return {}
        names = sorted({name for _, name in declared})
        rows = connection.execute(_PRESENT_TABLES, {"schema": self.schema, "names": names})
        present = {str(row.relname) for row in rows}
        return {key: table for key, table in declared.items() if key[1] in present}
