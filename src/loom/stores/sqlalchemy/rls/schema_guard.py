"""The guard of a store's schema, as the migrator calls it.

Every guard call resolves the guard first. The migrator acts as the owner
inside the schema on a guard at a compatible revision whose event triggers are
in place: migrations, partitions and ``create_schema`` all refuse anything
else with the same rule. The data tree runs as a declared bypass user.
"""

from __future__ import annotations

from collections.abc import Generator, Iterable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.audited import AuditedTables
from loom.core.model.partition import PartitionRange
from loom.core.model.scoped import ScopedTables
from loom.core.schema_names import schema_identifier, sql_identifier
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls.catalog import CATALOG, catalog_lines, catalog_parameters
from loom.stores.sqlalchemy.rls.guard_manifest import FUNCTIONS, GUARD_REVISIONS
from loom.stores.sqlalchemy.rls.integrity import (
    AUDIT_HORIZON_MONTHS,
    AUDIT_SUPPORTED,
    ENSURE_AUDIT_PARTITIONS,
)
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.registry import GuardRegistry
from loom.stores.sqlalchemy.scoped_ddl import (
    GUARD_OPTION,
    GUARD_PATH,
    MISSING_EVENT_TRIGGERS,
    MISSING_EVENT_TRIGGERS_STATE,
    GuardSearchPath,
    SyncExecutor,
)

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig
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
AUDIT_LOG_EXISTS: Final = "SELECT to_regclass(quote_ident(:schema) || '.audit_log') IS NOT NULL"
_MISSING_EVENT_TRIGGERS: Final = text(MISSING_EVENT_TRIGGERS)
_PREPARE_AUDIT_LOG: Final = text(PREPARE_AUDIT_LOG)
_PROTECT_AUDITED: Final = text(PROTECT_AUDITED)
_UNPROTECT_AUDITED: Final = text(UNPROTECT_AUDITED)
_REGISTERED_AUDITED: Final = text(REGISTERED_AUDITED)
_AUDIT_SUPPORTED: Final = text(AUDIT_SUPPORTED)
_AUDIT_LOG_EXISTS: Final = text(AUDIT_LOG_EXISTS)
_ENSURE_AUDIT_PARTITIONS: Final = text(ENSURE_AUDIT_PARTITIONS)


class GuardPurpose(StrEnum):
    """The command the migrator runs through the guard, as its refusals name it."""

    MIGRATIONS = "migrations"
    PARTITIONS = "partitions"
    CREATE_SCHEMA = "create_schema"


@dataclass(frozen=True, slots=True)
class SchemaGuard(SchemaProtection):
    """The guard serving ``store``'s schema for one run of the migrator."""

    @staticmethod
    def _require_declared(bootstrap: BootstrapConfig) -> None:
        """Refuse a store that declares no ``schema.guard``.

        Raises:
            ConfigError: As :meth:`BootstrapConfig.require_guard`.
        """
        bootstrap.require_guard()

    @staticmethod
    def require_expressible(scoped: ScopedTables, *, path: str) -> None:
        """Refuse a named boundary next to a scope the guard would also read as one.

        Raises:
            ConfigError: Naming the table and the store section.
        """
        for table in scoped.values():
            boundary = next(scope for scope in table.scopes if scope.is_boundary)
            others = [
                scope.scope
                for scope in table.scopes
                if scope is not boundary and scope.on == "both" and not scope.elevable
            ]
            if boundary.boundary and others:
                raise ConfigError(
                    f"{path}: table {table.name} names {boundary.scope!r} its boundary next to "
                    f"{', '.join(others)}, which the guard of schema.guard would also read as a "
                    "boundary; remove schema.guard or narrow those scopes"
                )

    @property
    def name(self) -> str:
        """The guard's own schema."""
        return self.bootstrap.require_guard()

    @property
    def path(self) -> GuardSearchPath:
        """The search path the guard's calls run under."""
        return GuardSearchPath.from_bootstrap(self.bootstrap)

    def admit(
        self, connection: Connection, lock_timeout: str, *, minimum: int | None = None
    ) -> None:
        """Take the schema's transaction lock, then refuse anyone but the migrator.

        The lock waits at most ``lock_timeout``; ``minimum`` is the guard
        revision the command needs, as :meth:`require_migrator` takes it.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """
        self._take_schema_lock(connection, lock_timeout)
        self.require_migrator(connection, minimum=minimum)

    def require_migrator(self, connection: Connection, *, minimum: int | None = None) -> None:
        """Refuse a connection that does not act as the owner inside the schema on a usable guard.

        A usable guard is at ``minimum`` or later, raised to the audit log's
        revision when the store audits, and has both its event triggers.

        Raises:
            ConfigError: Naming what the migrator found and to run ``apply_bootstrap``,
                the guard revision that is pending, or the missing event triggers.
        """
        owner = self.bootstrap.roles.owner
        user, landed = self._landing(connection)
        if user != owner or landed != self.schema:
            raise ConfigError(
                f"the migrator must act as {owner!r} inside schema {self.schema!r}, "
                f"found {user!r} in {landed!r}: run apply_bootstrap"
            )
        needed = GUARD_REVISIONS.required_for(audited=bool(self.store.audited), minimum=minimum)
        rows = connection.execute(CATALOG, catalog_parameters(self.name, (FUNCTIONS,)))
        GUARD_REVISIONS.require_functions(catalog_lines(rows)[FUNCTIONS], self.name, minimum=needed)
        rows = connection.execute(_MISSING_EVENT_TRIGGERS, {"guard": self.name})
        missing = sorted(str(row[0]) for row in rows)
        if missing:
            raise ConfigError(
                f"the guard of schema {self.schema!r} has {MISSING_EVENT_TRIGGERS_STATE} "
                f"event triggers {missing}: run apply_bootstrap again"
            )

    @contextmanager
    def partition_change(
        self, connection: Connection, lock_timeout: str, *, is_own_transaction: bool
    ) -> Generator[None]:
        """Admit the migrator on a guard that manages partitions and put the guard first.

        A transaction of the command's own closes with the guard's assertion; in
        the caller's, the application-first path is restored.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """
        self.admit(connection, lock_timeout, minimum=GUARD_REVISIONS.partition_revision)
        path = self.path
        if not is_own_transaction:
            with path.guard_first(connection):
                yield
            return
        path.put_guard_first(connection)
        yield
        path.assert_schema(connection)

    def create_partitions(
        self, connection: SyncExecutor, table: str, partitions: Iterable[PartitionRange]
    ) -> tuple[str, ...]:
        """Let the guard create, register and protect each missing partition of ``table``."""
        return self.path.table(table).create_partitions(connection, partitions)

    def detach_partitions(
        self, connection: SyncExecutor, table: str, names: Iterable[str], *, drop: bool
    ) -> tuple[str, ...]:
        """Let the guard unprotect and detach partitions of ``table``."""
        return self.path.table(table).detach_partitions(connection, names, drop=drop)

    def create_tables(self, connection: Connection, lock_timeout: str) -> None:
        """Create the store's tables as the migrator, each protected in the caller's transaction.

        The schema's lock is taken first and the migrator checked before any
        guard call. The listeners registered at compile time open the hatch and
        call the guard, guard first, for every scoped table; the audited tables
        are then reconciled and the guard's assertion closes the work.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """
        self.admit(connection, lock_timeout)
        path = self.path
        connection.info[GUARD_PATH] = path
        try:
            self.store.metadata.create_all(connection)
        finally:
            connection.info.pop(GUARD_PATH, None)
        path.put_guard_first(connection)
        self.reconcile_audited(connection, self.store.recording_audit_tables)
        path.assert_schema(connection)

    def prepare_run(self, connection: Connection) -> None:
        """Put the guard first and let it prepare the version tables."""
        path = self.path
        path.put_guard_first(connection)
        path.prepare_version_tables(connection)

    def close_revision(self, connection: Connection, *, revision: str, is_recording: bool) -> None:
        """Audit the tables the revision created, then run the guard's assertion."""
        del revision
        if is_recording:
            self.reconcile_present(connection)
        else:
            self.path.put_guard_first(connection)
        self.path.assert_schema(connection)

    def close_run(self, connection: Connection, *, is_moving: bool) -> None:
        """Reconcile the audited tables, then run the guard's assertion."""
        del is_moving
        self.reconcile_present(connection)
        self.path.assert_schema(connection)

    @property
    def operation_options(self) -> Mapping[str, Any]:
        """The guard's schema, which the guard operations call."""
        return {GUARD_OPTION: self.name}

    def require_data_user(self, connection: Connection) -> None:
        """Refuse a data run whose user is not a declared bypass user.

        Raises:
            ConfigError: Naming the user and the declaration it needs.
        """
        user, bypassrls = self._login_bypassrls(connection)
        if not bypassrls or user not in self.bootstrap.bypass_users:
            raise ConfigError(
                f"data migrations run as a declared bypass user; {user!r} is not one: "
                'connect with the URL of a database user declared with access="bypass"'
            )

    async def require_matching_models_at(self, database: DatabaseConfig) -> None:
        """Run :meth:`require_matching_registry` on a connection of its own to ``database``.

        Raises:
            ConfigError: As :meth:`require_matching_registry`.
        """
        async with StoreEngine(database).connect() as connection:
            await connection.run_sync(self.require_matching_registry)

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

    def reconcile_present(self, connection: Connection) -> None:
        """Put the guard first, then reconcile the declared audited tables that exist now.

        It runs in the caller's transaction. A declared table no revision has
        created yet (an autogenerate run on an empty schema, or an earlier
        revision) waits for the revision that does.
        """
        declared = self.store.recording_audit_tables
        self.path.put_guard_first(connection)
        self.reconcile_audited(connection, self._present(connection, declared))

    def _present(self, connection: Connection, declared: AuditedTables) -> AuditedTables:
        """The ``declared`` tables that exist in the schema now."""
        present = self.present_tables(connection, {name for _, name in declared})
        return {key: table for key, table in declared.items() if key[1] in present}
