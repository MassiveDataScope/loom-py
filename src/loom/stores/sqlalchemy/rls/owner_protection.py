"""The protection of a store without ``schema.guard``: plain SQL run by the schema's owner."""

from __future__ import annotations

import json
from collections.abc import Collection, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.audited import AuditedTable
from loom.core.model.partition import PartitionRange
from loom.core.model.scoped import ScopedTables
from loom.core.stores.database import SchemaUser
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls._groups import MigrationGroup
from loom.stores.sqlalchemy.rls.config import ALL_ROWS_GRANTS
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.schema_review import SchemaReview
from loom.stores.sqlalchemy.rls.table_protection import SET_DECLARATION_CLAUSE, DeclaredTable
from loom.stores.sqlalchemy.scoped_ddl import OWNER_OPTION, GuardProtection, SyncExecutor

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig

_TABLE_PROTECTION_SQL: Final = (
    "SELECT c.oid::bigint AS id, c.relname AS name, c.relrowsecurity AS is_protected, "
    "concat_ws(' ', c.relrowsecurity, c.relforcerowsecurity) AS row_security, "
    "ARRAY(SELECT jsonb_build_array(p.polname, p.polcmd, p.polpermissive, "
    "ARRAY(SELECT coalesce(r.rolname, 'PUBLIC') FROM unnest(p.polroles) AS o(oid) "
    "LEFT JOIN pg_roles r ON r.oid = o.oid ORDER BY 1), "
    "pg_get_expr(p.polqual, p.polrelid), pg_get_expr(p.polwithcheck, p.polrelid))::text "
    "FROM pg_policy p WHERE p.polrelid = c.oid ORDER BY p.polname) AS policies, "
    "ARRAY(SELECT concat_ws(' ', t.tgenabled, t.tgtype, t.tgfoid::bigint, t.tgqual IS NULL) "
    "FROM pg_trigger t WHERE t.tgrelid = c.oid AND t.tgname = 'loom_refuse_truncate') "
    "AS truncate_trigger "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') ORDER BY c.relname"
)
_TABLE_PROTECTION: Final = text(_TABLE_PROTECTION_SQL)
_ALL_ROWS_ROLES_SQL: Final = (
    "SELECT r.rolname, r.rolbypassrls, has_schema_privilege(r.oid, n.oid, 'USAGE') AS has_usage "
    "FROM pg_roles r JOIN pg_namespace n ON n.nspname = :schema "
    "WHERE r.rolname = ANY(CAST(:names AS text[]))"
)
_ALL_ROWS_ROLES: Final = text(_ALL_ROWS_ROLES_SQL)
_GRANT_ALL_ROWS_SQL: Final = """
DO $$
DECLARE
  declaration jsonb := current_setting('loom.table.declaration')::jsonb;
  app text := declaration->>'schema';
  holder record;
  relation record;
  target text;
  privileges text;
BEGIN
  FOR holder IN SELECT key AS name, value AS grants
    FROM jsonb_each(declaration->'users') ORDER BY key
  LOOP
    FOR relation IN
      SELECT c.relname AS name,
             CASE WHEN c.relkind = 'S' THEN 'sequences'
                  WHEN declaration->'version_tables' ? c.relname THEN 'version_table'
                  ELSE 'tables' END AS kind
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = app AND c.relkind IN ('r', 'p', 'S')
        AND (declaration->>'relations' IS NULL OR declaration->'relations' ? c.relname)
      ORDER BY c.relname
    LOOP
      target := format('%s %I.%I',
        CASE relation.kind WHEN 'sequences' THEN 'SEQUENCE' ELSE 'TABLE' END, app, relation.name);
      EXECUTE format('REVOKE ALL ON %s FROM %I CASCADE', target, holder.name);
      SELECT string_agg(value, ', ') INTO privileges
      FROM jsonb_array_elements_text(holder.grants->relation.kind);
      IF privileges IS NOT NULL THEN
        EXECUTE format('GRANT %s ON %s TO %I', privileges, target, holder.name);
      END IF;
    END LOOP;
  END LOOP;
END $$
"""
_GRANT_ALL_ROWS: Final = text(_GRANT_ALL_ROWS_SQL)
_PROTECTION_CHECKS: Final = (
    ("table.rls", "row_security"),
    ("table.policies", "policies"),
    ("table.truncate_trigger", "truncate_trigger"),
)


@dataclass(slots=True)
class _RevisionProtection:
    """What each protected table of the open revision must still hold when it closes.

    A table is expected to hold what it held when the revision began, or what
    loom's protect left on it; loom's unprotect expects nothing of it. Held by
    the run, not by a transaction, so an ``autocommit_block`` keeps it. A run
    that never began it, such as a read-only one, is not compared.
    """

    expected: dict[int, Any] | None = None

    def begin(self, connection: Connection, schema: str) -> None:
        """Expect of the next revision what ``schema``'s protected tables hold now."""
        rows = self._tables(connection, schema)
        self.expected = {row.id: row for row in rows if row.is_protected}

    def expect(self, connection: SyncExecutor, schema: str, tables: Collection[str]) -> None:
        """Expect of ``tables`` what they hold now, after loom protected them."""
        if self.expected is None or not tables:
            return
        rows = self._tables(connection, schema)
        self._forget(rows, tables)
        self.expected.update({row.id: row for row in rows if row.name in tables})

    def release(self, connection: SyncExecutor, schema: str, tables: Collection[str]) -> None:
        """Expect nothing of ``tables``, which loom unprotected."""
        if self.expected is not None and tables:
            self._forget(self._tables(connection, schema), tables)

    def require_kept(self, connection: Connection, schema: str, revision: str) -> None:
        """Refuse a table that no longer holds what is expected of it.

        A table is the one with the same oid, else the one with its name; one
        that is gone altogether is left out. What the tables hold now is what
        the next revision begins with.

        Raises:
            ConfigError: Naming the revision, each table and what differs.
        """
        if self.expected is None:
            return
        rows = self._tables(connection, schema)
        by_id = {row.id: row for row in rows}
        by_name = {row.name: row for row in rows}
        differences = [
            f"{check} {before.name}"
            for table_id, before in self.expected.items()
            if (after := by_id.get(table_id) or by_name.get(before.name)) is not None
            for check, column in _PROTECTION_CHECKS
            if getattr(before, column) != getattr(after, column)
        ]
        if differences:
            raise ConfigError(
                f"revision {revision} changes the protection of a table outside loom's "
                f"operations: {', '.join(differences)}; change it between "
                "op.unprotect_scoped_table and op.protect_scoped_table"
            )
        self.begin(connection, schema)

    def _forget(self, rows: Sequence[Any], tables: Collection[str]) -> None:
        """Drop the expectations of the tables now named ``tables`` and of those they replaced."""
        present = {row.id for row in rows}
        current = {row.id for row in rows if row.name in tables}
        self.expected = {
            table_id: before
            for table_id, before in (self.expected or {}).items()
            if table_id not in current and (before.name not in tables or table_id in present)
        }

    @staticmethod
    def _tables(connection: SyncExecutor, schema: str) -> Sequence[Any]:
        return list(connection.execute(_TABLE_PROTECTION, {"schema": schema}))


@dataclass(frozen=True, slots=True)
class OwnerProtection(SchemaProtection):
    """The tables of ``store``'s schema, protected by their owner without a guard.

    Every migration transaction runs with ``row_security = off``, so the owner's
    rows-changing statement on a protected table fails instead of changing
    nothing. The owner also sets the grants of the ``read_all`` and
    ``write_all`` users, whose roles an administrator creates with ``BYPASSRLS``.
    """

    refuses_filtered_rows: ClassVar[bool] = True
    _revision: _RevisionProtection = field(
        default_factory=_RevisionProtection, compare=False, repr=False
    )

    @staticmethod
    def require_supported(
        scoped: ScopedTables,
        audited: Collection[AuditedTable],
        database_users: Mapping[str, SchemaUser] | None,
        *,
        path: str,
    ) -> None:
        """Refuse what a store without a guard cannot protect yet.

        Args:
            scoped: The store's scoped tables.
            audited: The store's audited tables.
            database_users: The store's ``schema.database_users``.
            path: Dotted path of the store's section, which the message names.

        Raises:
            ConfigError: Naming everything found that needs ``schema.guard``.
        """
        bypass = sorted(
            name for name, user in (database_users or {}).items() if user.access == "bypass"
        )
        found = [
            f"{what} ({', '.join(names)})"
            for what, names in (
                ("audited models", sorted(table.name for table in audited)),
                ("elevable=True scopes", sorted(scoped.elevable_scopes)),
            )
            if names
        ]
        if not found and not bypass:
            return
        message = f"{path} declares no schema.guard"
        if found:
            message += f", which these need: {'; '.join(found)}; declare schema.guard"
        if bypass:
            message += (
                f'. Users with access: "bypass" ({", ".join(bypass)}) need a guard: without '
                'one, write access: "read_all" or "write_all"'
            )
        raise ConfigError(message)

    def require_migrator(self, connection: Connection) -> None:
        """Refuse a connection that does not act as the owner inside the schema.

        It also refuses, before any revision, a ``read_all`` or ``write_all`` user
        whose role does not exist, lacks ``BYPASSRLS`` or has no ``USAGE`` on the schema.

        Raises:
            ConfigError: Naming what the migrator found.
        """
        owner = self.bootstrap.roles.owner
        user, landed = self._landing(connection)
        if user != owner or landed != self.schema:
            raise ConfigError(
                f"the migrator must act as {owner!r} inside schema {self.schema!r}, "
                f"found {user!r} in {landed!r}: make its login a member of {owner!r}, with "
                f"role = {owner!r} and search_path = {self.schema!r} set for it"
            )
        self._require_all_rows_roles(connection)

    def _require_all_rows_roles(self, connection: Connection) -> None:
        users = self.bootstrap.all_rows_users
        rows = connection.execute(_ALL_ROWS_ROLES, {"schema": self.schema, "names": list(users)})
        roles = {str(row.rolname): row for row in rows}
        refused: list[str] = []
        for name in users:
            role = roles.get(name)
            if role is None:
                refused.append(f"{name} (does not exist)")
                continue
            lacking = [
                what
                for what, is_held in (
                    ("BYPASSRLS", role.rolbypassrls),
                    ("USAGE on the schema", role.has_usage),
                )
                if not is_held
            ]
            if lacking:
                refused.append(f"{name} (lacks {' and '.join(lacking)})")
        if refused:
            raise ConfigError(
                f"{self.store.path}.schema.database_users declares users with access read_all "
                f"or write_all whose role cannot reach every row: {', '.join(refused)}; an "
                "administrator creates each with LOGIN BYPASSRLS and USAGE on schema "
                f"{self.schema!r}"
            )

    def require_data_user(self, connection: Connection) -> None:
        """Refuse a data run unless a declared ``write_all`` user lands in the schema.

        Raises:
            ConfigError: Naming what the data run found and what it needs.
        """
        user, bypassrls = self._login_bypassrls(connection)
        if not bypassrls or self.bootstrap.all_rows_users.get(user) != "write_all":
            raise ConfigError(
                f"data migrations run as a declared write_all user; {user!r} is not one: "
                'connect with the URL of a database user declared with access="write_all" '
                f"in {self.store.path}.schema.database_users, whose role has BYPASSRLS"
            )
        _, landed = self._landing(connection)
        if landed != self.schema:
            raise ConfigError(
                f"data migrations of schema {self.schema!r} run inside it, found {user!r} in "
                f"{landed!r}: set search_path = {self.schema!r} for it"
            )

    def prepare_run(self, connection: Connection) -> None:
        """Create every version table when absent, and read what protects the tables."""
        data = self.bootstrap.names.data_version_table
        for table in (*self.bootstrap.structure_version_tables, data):
            DeclaredTable(self.schema, table).create_version_table(connection)
        self._revision.begin(connection, self.schema)

    def close_revision(self, connection: Connection, *, revision: str, is_recording: bool) -> None:
        """Refuse a revision that changed a table's protection by hand.

        The schema review only applies the models at head, so this is what
        keeps an earlier revision from committing a weakened table. The all-rows
        users' grants are then set, before the review reads them.

        Raises:
            ConfigError: As :meth:`_RevisionProtection.require_kept`.
        """
        self._revision.require_kept(connection, self.schema, revision)
        self._grant_all_rows(connection)

    def close_run(self, connection: Connection, *, is_moving: bool) -> None:
        """Set the all-rows users' grants when the command moves the database.

        Every revision already set them; this covers an ``upgrade`` with no
        revision to run, after a user was added to the declaration.
        """
        if is_moving:
            self._grant_all_rows(connection)

    def _grant_all_rows(
        self, connection: SyncExecutor, relations: Sequence[str] | None = None
    ) -> None:
        """Replace what each all-rows user holds on ``relations``, by default on every one.

        Those are the schema's tables and sequences.
        """
        users = self.bootstrap.all_rows_users
        if not users or (relations is not None and not relations):
            return
        declaration = {
            "schema": self.schema,
            "version_tables": self.bootstrap.structure_version_tables,
            "users": {name: asdict(ALL_ROWS_GRANTS[access]) for name, access in users.items()},
            "relations": relations,
        }
        connection.execute(SET_DECLARATION_CLAUSE, {"declaration": json.dumps(declaration)})
        connection.execute(_GRANT_ALL_ROWS)

    def operation_options(self) -> Mapping[str, Any]:
        """This protection, which the table operations call."""
        return {OWNER_OPTION: self}

    async def require_matching_models_at(self, database: DatabaseConfig) -> None:
        """Review the schema against the models, on a connection of its own to ``database``.

        A column that became a scope changes no DDL Alembic compares.

        Raises:
            ConfigError: Listing every finding.
        """
        async with StoreEngine(database).connect() as connection:
            await connection.run_sync(self._require_reviewed)

    def _require_reviewed(self, connection: Connection) -> None:
        behind = [
            group
            for group in MigrationGroup.declared_by(self.store).values()
            if not group.is_at_head(connection, self.schema)
        ]
        pending = MigrationGroup.tables_of(behind)
        SchemaReview.read(connection, self.store, pending=pending).require_clean()

    def create_tables(self, connection: Connection, lock_timeout: str) -> None:
        """Create the store's tables, protect or grant those this call created, and review.

        Raises:
            ConfigError: As :meth:`require_migrator`, or when the schema then
                differs from what the models declare.
        """
        self._take_schema_lock(connection, lock_timeout)
        self.require_migrator(connection)
        declared = {table.name for table in self.store.metadata.tables.values()}
        present = self.present_tables(connection, declared)
        self.store.metadata.create_all(connection)
        grants = self.store.owner_grants()
        for name in sorted(declared - present):
            if (scoped := self.store.scoped.by_name.get(name)) is not None:
                protection = GuardProtection.for_owner(scoped)
                self.protect(connection, name, protection.scopes, protection.privileges)
            elif name in grants:
                self.grant(connection, name, *grants[name])
        self._grant_all_rows(connection)
        SchemaReview.read(connection, self.store).require_clean()

    def protect(
        self,
        connection: SyncExecutor,
        table: str,
        scopes: Sequence[Mapping[str, Any]],
        privileges: Sequence[str],
    ) -> None:
        """Protect the scoped table ``table`` with a revision's scopes and privileges."""
        DeclaredTable(self.schema, table).protect(
            connection,
            GuardProtection(scopes, privileges),
            readers=self.bootstrap.names.readers,
            writers=self.bootstrap.names.writers,
        )
        self._revision.expect(connection, self.schema, (table,))

    def unprotect(self, connection: SyncExecutor, table: str) -> None:
        """Remove the protection of ``table`` and every grant on it but the owner's."""
        DeclaredTable(self.schema, table).unprotect(connection)
        self._revision.release(connection, self.schema, (table,))

    @contextmanager
    def partition_change(
        self, connection: Connection, lock_timeout: str, *, is_own_transaction: bool
    ) -> Generator[None]:
        """Admit the migrator under the schema lock.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """
        del is_own_transaction
        self._take_schema_lock(connection, lock_timeout)
        self.require_migrator(connection)
        yield

    def create_partitions(
        self, connection: SyncExecutor, table: str, partitions: Iterable[PartitionRange]
    ) -> tuple[str, ...]:
        """Create each partition of ``table`` closed; the names of those created.

        The all-rows users' grants are set on those.
        """
        parent = DeclaredTable(self.schema, table)
        present = parent.partition_names(connection)
        created: list[str] = []
        for partition in partitions:
            parent.create_partition(
                connection,
                partition,
                readers=self.bootstrap.names.readers,
                writers=self.bootstrap.names.writers,
            )
            if partition.name not in present:
                created.append(partition.name)
        self._revision.expect(connection, self.schema, created)
        self._grant_all_rows(connection, created)
        return tuple(created)

    def detach_partitions(
        self, connection: SyncExecutor, table: str, names: Iterable[str], *, drop: bool
    ) -> tuple[str, ...]:
        """Detach, and with ``drop`` drop, partitions of ``table``; the names of those detached.

        The all-rows users' grants are set again on those kept.
        """
        parent = DeclaredTable(self.schema, table)
        present = parent.partition_names(connection)
        detached: list[str] = []
        for name in names:
            parent.detach_partition(connection, name, drop=drop)
            if name in present:
                detached.append(name)
        self._revision.release(connection, self.schema, detached)
        if not drop:
            self._grant_all_rows(connection, detached)
        return tuple(detached)

    def drop_partitions(self, connection: SyncExecutor, table: str) -> None:
        """Detach and drop every partition ``table`` has now."""
        names = DeclaredTable(self.schema, table).partition_names(connection)
        self.detach_partitions(connection, table, names, drop=True)

    def grant(
        self,
        connection: SyncExecutor,
        table: str,
        readers_privileges: Sequence[str],
        writers_privileges: Sequence[str],
    ) -> None:
        """Set the two groups' grants on the unscoped table ``table``."""
        DeclaredTable(self.schema, table).grant(
            connection,
            readers_privileges,
            writers_privileges,
            readers=self.bootstrap.names.readers,
            writers=self.bootstrap.names.writers,
        )
