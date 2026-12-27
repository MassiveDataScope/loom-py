"""The protection of a store without ``schema.guard``: plain SQL run by the schema's owner."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.audited import AuditedTable
from loom.core.model.scoped import ScopedTables
from loom.core.stores.database import SchemaUser
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.schema_review import SchemaReview
from loom.stores.sqlalchemy.rls.table_protection import (
    CREATE_VERSION_TABLES,
    SET_DECLARATION,
    DeclaredTable,
)
from loom.stores.sqlalchemy.scoped_ddl import OWNER_OPTION, GuardProtection, SyncExecutor

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig

_SET_DECLARATION: Final = text(SET_DECLARATION)
_CREATE_VERSION_TABLES: Final = text(CREATE_VERSION_TABLES)


@dataclass(frozen=True, slots=True)
class OwnerProtection(SchemaProtection):
    """The tables of ``store``'s schema, protected by their owner without a guard.

    Every migration transaction runs with ``row_security = off``, so the owner's
    rows-changing statement on a protected table fails instead of changing
    nothing.
    """

    refuses_filtered_rows: ClassVar[bool] = True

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
                ('users with access: "bypass"', bypass),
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

    def require_bypass(self, connection: Connection) -> None:
        """Refuse every data run: it needs a bypass user, which a guard declares.

        Raises:
            ConfigError: Always.
        """
        del connection
        raise ConfigError(
            "data migrations run as a declared bypass user, which needs schema.guard; "
            f"{self.store.path} declares none"
        )

    def prepare_run(self, connection: Connection) -> None:
        """Create both version tables when they are absent."""
        names = self.bootstrap.names
        declaration = {
            "schema": self.schema,
            "version_tables": [names.version_table, names.data_version_table],
        }
        connection.execute(_SET_DECLARATION, {"declaration": json.dumps(declaration)})
        connection.execute(_CREATE_VERSION_TABLES)

    def close_revision(self, connection: Connection, *, is_recording: bool) -> None:
        """Nothing: the schema review is what closes a revision."""

    def close_run(self, connection: Connection) -> None:
        """Nothing: the schema review is what closes a run."""

    def operation_options(self) -> Mapping[str, Any]:
        """This protection, which the table operations call."""
        return {OWNER_OPTION: self}

    async def require_matching_registry_at(self, database: DatabaseConfig) -> None:
        """Nothing: without a guard no registry is kept."""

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
        grants = self.store.unscoped_grants()
        for name in sorted(declared - present):
            if (scoped := self.store.scoped.by_name.get(name)) is not None:
                protection = GuardProtection.for_owner(scoped)
                self.protect(connection, name, protection.scopes, protection.privileges)
            elif name in grants:
                self.grant(connection, name, *grants[name])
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

    def unprotect(self, connection: SyncExecutor, table: str) -> None:
        """Remove the protection :meth:`protect` gave ``table``."""
        DeclaredTable(self.schema, table).unprotect(
            connection,
            readers=self.bootstrap.names.readers,
            writers=self.bootstrap.names.writers,
        )

    def grant(
        self,
        connection: SyncExecutor,
        table: str,
        readers_privileges: Sequence[str],
        writers_privileges: Sequence[str],
    ) -> None:
        """Grant the unscoped table ``table``'s privileges to the two groups."""
        DeclaredTable(self.schema, table).grant(
            connection,
            readers_privileges,
            writers_privileges,
            readers=self.bootstrap.names.readers,
            writers=self.bootstrap.names.writers,
        )
