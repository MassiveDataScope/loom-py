"""The protection of a store without ``schema.guard``: plain SQL run by the schema's owner."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.audited import AuditedTable
from loom.core.model.scoped import ScopedTables
from loom.core.stores.database import SchemaUser
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.schema_review import SchemaReview
from loom.stores.sqlalchemy.rls.table_protection import SET_DECLARATION, DeclaredTable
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
_SET_DECLARATION: Final = text(SET_DECLARATION)
_GRANT_ALL_ROWS_SQL: Final = """
DO $$
DECLARE
  declaration jsonb := current_setting('loom.table.declaration')::jsonb;
  app text := declaration->>'schema';
  holder record;
  relation record;
BEGIN
  FOR holder IN SELECT key AS name, value AS access
    FROM jsonb_each_text(declaration->'users') ORDER BY key
  LOOP
    FOR relation IN
      SELECT c.relname AS name, c.relkind = 'S' AS is_sequence
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = app AND c.relkind IN ('r', 'p', 'S') ORDER BY c.relname
    LOOP
      IF relation.is_sequence THEN
        EXECUTE format('REVOKE ALL ON SEQUENCE %I.%I FROM %I CASCADE',
                       app, relation.name, holder.name);
        IF holder.access = 'write_all' THEN
          EXECUTE format('GRANT USAGE ON SEQUENCE %I.%I TO %I', app, relation.name, holder.name);
        END IF;
      ELSE
        EXECUTE format('REVOKE ALL ON %I.%I FROM %I CASCADE', app, relation.name, holder.name);
        EXECUTE format('GRANT %s ON %I.%I TO %I',
          CASE WHEN holder.access = 'read_all' OR relation.name = declaration->>'version_table'
               THEN 'SELECT' ELSE 'SELECT, INSERT, UPDATE, DELETE' END,
          app, relation.name, holder.name);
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

    def expect(self, connection: SyncExecutor, schema: str, table: str) -> None:
        """Expect of ``table`` what it holds now, after loom protected it."""
        if self.expected is None:
            return
        rows = self._tables(connection, schema)
        self._forget(rows, table)
        self.expected.update({row.id: row for row in rows if row.name == table})

    def release(self, connection: SyncExecutor, schema: str, table: str) -> None:
        """Expect nothing of ``table``, which loom unprotected."""
        if self.expected is not None:
            self._forget(self._tables(connection, schema), table)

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

    def _forget(self, rows: Sequence[Any], table: str) -> None:
        """Drop the expectations of the table now named ``table`` and of one it replaced."""
        present = {row.id for row in rows}
        current = {row.id for row in rows if row.name == table}
        self.expected = {
            table_id: before
            for table_id, before in (self.expected or {}).items()
            if table_id not in current and (before.name != table or table_id in present)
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
        partitioned = sorted(t.name for t in scoped.values() if t.partition_by is not None)
        bypass = sorted(
            name for name, user in (database_users or {}).items() if user.access == "bypass"
        )
        found = [
            f"{what} ({', '.join(names)})"
            for what, names in (
                ("audited models", sorted(table.name for table in audited)),
                ("range-partitioned models", partitioned),
                ("elevable=True scopes", sorted(scoped.elevable_scopes)),
                ('users with access: "bypass", written "read_all" or "write_all" here', bypass),
            )
            if names
        ]
        if found:
            raise ConfigError(
                f"{path} declares no schema.guard, which these need: {'; '.join(found)}; "
                "declare schema.guard"
            )

    def require_migrator(self, connection: Connection) -> None:
        """Refuse a connection that does not act as the owner inside the schema.

        It also refuses, before any revision, a ``read_all`` or ``write_all`` user
        whose role does not exist or lacks ``BYPASSRLS``.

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
        bypass = SchemaReview.read_bypass(connection, users)
        refused = [
            f"{name} ({'lacks BYPASSRLS' if name in bypass else 'does not exist'})"
            for name in users
            if not bypass.get(name)
        ]
        if refused:
            raise ConfigError(
                f"{self.store.path}.schema.database_users declares users with access read_all "
                f"or write_all whose role cannot reach every row: {', '.join(refused)}; an "
                "administrator creates each with LOGIN BYPASSRLS and USAGE on schema "
                f"{self.schema!r}"
            )

    def require_data_user(self, connection: Connection) -> None:
        """Refuse a data run whose user is not a declared ``write_all`` user.

        Raises:
            ConfigError: Naming the user and the declaration it needs.
        """
        user, bypass = self._login_bypass(connection)
        if not bypass or self.bootstrap.all_rows_users.get(user) != "write_all":
            raise ConfigError(
                f"data migrations run as a declared write_all user; {user!r} is not one: "
                'connect with the URL of a database user declared with access="write_all" '
                f"in {self.store.path}.schema.database_users, whose role has BYPASSRLS"
            )

    def prepare_run(self, connection: Connection) -> None:
        """Create both version tables when absent, and read what protects the tables."""
        names = self.bootstrap.names
        for table in (names.version_table, names.data_version_table):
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

    def _grant_all_rows(self, connection: Connection) -> None:
        """Replace what each all-rows user holds on the schema's tables and sequences."""
        users = self.bootstrap.all_rows_users
        if not users:
            return
        declaration = {
            "schema": self.schema,
            "version_table": self.bootstrap.names.version_table,
            "users": users,
        }
        connection.execute(_SET_DECLARATION, {"declaration": json.dumps(declaration)})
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
        SchemaReview.read(connection, self.store).require_clean()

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
        self._revision.expect(connection, self.schema, table)

    def unprotect(self, connection: SyncExecutor, table: str) -> None:
        """Remove the protection of ``table`` and every grant on it but the owner's."""
        DeclaredTable(self.schema, table).unprotect(connection)
        self._revision.release(connection, self.schema, table)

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
