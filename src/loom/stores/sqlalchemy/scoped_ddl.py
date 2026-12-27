"""Calls to the guard: the search path they run under, a table's calls, and the DDL listeners.

Every statement is a constant; the schema, table, scopes and privileges travel
as bound parameters and Postgres quotes them. loom names nothing.
:class:`GuardSearchPath` puts the guard first for a call and restores the
application-first path table DDL needs; :class:`GuardTable` makes each call
about one table. The listeners call the guard next to a table's creation, so
it is protected in the same transaction; they fire only on Postgres, so
another dialect creates plain tables.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Collection, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Final, Protocol, get_args

from sqlalchemy import Connection, Table, event, text
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model.field import Reach
from loom.core.model.partition import PartitionRange
from loom.core.model.privilege import Privilege
from loom.core.model.scoped import ScopedTable
from loom.core.schema_names import schema_identifier, sql_identifier

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.rls.config import BootstrapConfig

SCHEMA_KEY: Final = "loom.schema"
GUARD_PATH: Final = "loom.guard_path"
GUARD_OPTION: Final = "loom_guard"
"""The Alembic option holding the guard's schema, which the guard operations read."""
OWNER_OPTION: Final = "loom_owner"
"""The Alembic option holding the owner's protection of a schema without a guard."""
POSTGRES_DIALECT: Final = "postgresql"
_REGISTERED: Final = "loom.scoped_ddl"
_TIMEOUT: Final = re.compile(r"^\d+(ms|s|min)?$")
_ORDER: Final = (Privilege.SELECT, Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE)

OPEN_HATCH: Final = "SELECT open_hatch()"
PREPARE_VERSION_TABLES: Final = "SELECT prepare_version_tables()"
PROTECT: Final = (
    "SELECT protect_scoped_table(to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)), "
    "CAST(:scopes AS jsonb), CAST(:privileges AS text[]))"
)
UNPROTECT: Final = (
    "SELECT unprotect_scoped_table(to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)))"
)
GRANT_TABLE: Final = (
    "SELECT grant_table(to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)), "
    "CAST(:readers AS text[]), CAST(:writers AS text[]))"
)
ASSERT_SCHEMA: Final = "SELECT assert_scoped_schema()"
CREATE_RANGE_PARTITION: Final = (
    "SELECT create_range_partition("
    "to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)), "
    "CAST(:partition AS text), CAST(:lower AS text), CAST(:upper AS text))"
)
DETACH_PARTITION: Final = (
    "SELECT detach_partition(to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)), "
    "CAST(:partition AS text), CAST(:drop AS boolean))"
)
PARTITIONS: Final = (
    "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
    "WHERE i.inhparent = to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)) "
    "ORDER BY c.relname"
)
LANDING: Final = "SELECT current_user, current_schema()"
GUARD_FIRST: Final = (
    "SELECT set_config('search_path', quote_ident(:guard) || ', pg_catalog, pg_temp', true)"
)
APP_FIRST: Final = (
    "SELECT set_config('search_path', quote_ident(:schema) || ', ' || quote_ident(:guard), true)"
)
_SCHEMA_LOCK_KEY: Final = "hashtextextended('loom.schema:' || :schema, 0)"
SCHEMA_LOCK: Final = "SELECT pg_advisory_xact_lock(" + _SCHEMA_LOCK_KEY + ")"
SESSION_LOCK: Final = "SELECT pg_advisory_lock(" + _SCHEMA_LOCK_KEY + ")"
SESSION_UNLOCK: Final = "SELECT pg_advisory_unlock(" + _SCHEMA_LOCK_KEY + ")"
LOCK_TIMEOUT: Final = "SELECT set_config('lock_timeout', :lock, true)"
DEFAULT_LOCK_TIMEOUT: Final = "5s"
DEFAULT_STATEMENT_TIMEOUT: Final = "60s"
MISSING_EVENT_TRIGGERS_STATE: Final = "missing or misconfigured"
MISSING_EVENT_TRIGGERS: Final = (
    "SELECT t.name FROM (VALUES (:guard || '_ddl', 'ddl_command_end', 'on_ddl_end'), "
    "(:guard || '_drop', 'sql_drop', 'on_sql_drop')) AS t(name, event, handler) "
    "WHERE NOT EXISTS (SELECT 1 FROM pg_event_trigger e "
    "JOIN pg_proc p ON p.oid = e.evtfoid JOIN pg_namespace n ON n.oid = p.pronamespace "
    "WHERE e.evtname = t.name AND e.evtevent = t.event AND e.evtenabled = 'A' "
    "AND e.evttags IS NULL AND e.evtowner = n.nspowner AND n.nspname = :guard "
    "AND p.proname = t.handler AND p.pronargs = 0)"
)

_OPEN_HATCH: Final = text(OPEN_HATCH)
_PROTECT: Final = text(PROTECT)
_UNPROTECT: Final = text(UNPROTECT)
_GRANT_TABLE: Final = text(GRANT_TABLE)
_ASSERT_SCHEMA: Final = text(ASSERT_SCHEMA)
_PREPARE_VERSION_TABLES: Final = text(PREPARE_VERSION_TABLES)
_CREATE_RANGE_PARTITION: Final = text(CREATE_RANGE_PARTITION)
_DETACH_PARTITION: Final = text(DETACH_PARTITION)
_PARTITIONS: Final = text(PARTITIONS)
_GUARD_FIRST: Final = text(GUARD_FIRST)
_APP_FIRST: Final = text(APP_FIRST)


class SyncExecutor(Protocol):
    """A synchronous connection, or the bind Alembic hands an operation."""

    def execute(self, statement: Any, parameters: Any = ..., /) -> Any: ...


@dataclass(frozen=True, slots=True)
class GuardSearchPath:
    """The search path under which the guard of ``schema`` is called, and its schema-wide calls.

    Each scoped-table call to the guard resolves the guard first, so the
    application schema never shadows a guard routine; table DDL needs the
    application schema first, then the guard. One call runs without it: the
    DDL listener opens the hatch directly when no path is on the connection,
    outside ``StoreSchema.create_tables``, where the guard's name is unknown.
    """

    schema: str
    guard: str

    @classmethod
    def from_bootstrap(cls, bootstrap: BootstrapConfig) -> GuardSearchPath:
        """The search path of the guard ``bootstrap`` installs for its schema."""
        return cls(bootstrap.schema, bootstrap.require_guard())

    def put_guard_first(self, connection: SyncExecutor) -> None:
        """Resolve the guard before any other schema, for the rest of the transaction."""
        connection.execute(_GUARD_FIRST, {"guard": self.guard})

    def put_application_first(self, connection: SyncExecutor) -> None:
        """Restore the path table DDL needs: the application schema, then the guard."""
        connection.execute(_APP_FIRST, {"schema": self.schema, "guard": self.guard})

    @contextmanager
    def guard_first(self, connection: SyncExecutor) -> Generator[None]:
        """Put the guard first for the block, then restore the application-first path.

        A ``DBAPIError`` leaves the path as it is: it aborted the transaction,
        whose rollback restores the path and refuses any further statement.
        """
        self.put_guard_first(connection)
        aborted = False
        try:
            yield
        except DBAPIError:
            aborted = True
            raise
        finally:
            if not aborted:
                self.put_application_first(connection)

    def open_hatch(self, connection: SyncExecutor) -> None:
        """Open the hatch of the guard of ``schema`` for the rest of the transaction.

        The caller has put the guard first.
        """
        connection.execute(_OPEN_HATCH)

    def assert_schema(self, connection: SyncExecutor) -> None:
        """Run the guard's assertion over ``schema``; the caller has put the guard first."""
        connection.execute(_ASSERT_SCHEMA)

    def prepare_version_tables(self, connection: SyncExecutor) -> None:
        """Let the guard prepare the version tables of ``schema``; the caller has put it first."""
        connection.execute(_PREPARE_VERSION_TABLES)

    def table(self, name: str) -> GuardTable:
        """The table ``name`` of the application schema, as the guard is called about it."""
        return GuardTable(self.schema, name)


@dataclass(frozen=True, slots=True)
class GuardProtection:
    """The scope documents and privileges the guard protects a scoped table with.

    Both are the format revision files store: ``scopes`` holds one document per
    scoped column, ``{"col", "scope", "on", "elevable"}`` for a guard and
    ``{"col", "scope", "on", "boundary"}`` for a schema without one,
    ``privileges`` the privilege names in canonical order.
    """

    scopes: Sequence[Mapping[str, Any]]
    privileges: Sequence[str]

    @classmethod
    def from_scoped(cls, scoped: ScopedTable) -> GuardProtection:
        """The protection ``scoped`` declares, after validating each scope column and reach.

        Raises:
            InvalidValue: When a scope column is not a usable SQL identifier or
                a scope's reach is unknown.
        """
        for scope in scoped.scopes:
            sql_identifier(scope.column)
            if scope.on not in get_args(Reach):
                raise InvalidValue(
                    f"scope {scope.scope!r} has reach {scope.on!r}; "
                    f"expected one of {get_args(Reach)}"
                )
        scopes = [
            {"col": s.column, "scope": s.scope, "on": s.on, "elevable": s.elevable}
            for s in scoped.scopes
        ]
        return cls(scopes, cls.privilege_names(scoped.privileges))

    @classmethod
    def for_owner(cls, scoped: ScopedTable) -> GuardProtection:
        """The protection ``scoped`` declares, as the owner applies it without a guard.

        Raises:
            InvalidValue: As :meth:`from_scoped`.
        """
        guarded = cls.from_scoped(scoped)
        scopes = [
            {"col": s.column, "scope": s.scope, "on": s.on, "boundary": s.is_boundary}
            for s in scoped.scopes
        ]
        return cls(scopes, guarded.privileges)

    @staticmethod
    def privilege_names(privileges: frozenset[Privilege]) -> list[str]:
        """The privileges in the guard's canonical order."""
        return [privilege.value for privilege in _ORDER if privilege in privileges]

    @classmethod
    def group_privilege_names(
        cls,
        privileges: Mapping[str, frozenset[Privilege]],
    ) -> tuple[list[str], list[str]]:
        """The privileges of an unscoped table's readers and writers, in canonical order."""
        readers = cls.privilege_names(privileges.get("readers", frozenset()))
        writers = cls.privilege_names(privileges.get("writers", frozenset()))
        return readers, writers


@dataclass(frozen=True, slots=True)
class GuardTable:
    """One table of an application schema, as guard calls name it.

    The schema and the name travel as bound parameters; the guard quotes them.
    Each call expects the guard first on the search path.

    Raises:
        InvalidValue: When the schema or the name is not an identifier Postgres
            keeps as written.
    """

    schema: str
    name: str

    def __post_init__(self) -> None:
        schema_identifier(self.schema)
        sql_identifier(self.name)

    def protect(self, connection: SyncExecutor, protection: GuardProtection) -> None:
        """Register and protect the table with ``protection``."""
        scopes, privileges = json.dumps(protection.scopes), protection.privileges
        connection.execute(
            _PROTECT, {**self._parameters, "scopes": scopes, "privileges": privileges}
        )

    def unprotect(self, connection: SyncExecutor) -> None:
        """Unregister the table and drop its protection; the hatch is open."""
        connection.execute(_UNPROTECT, self._parameters)

    def grant(
        self, connection: SyncExecutor, readers: Sequence[str], writers: Sequence[str]
    ) -> None:
        """Grant an unscoped table's privileges to the schema's reader and writer groups."""
        connection.execute(
            _GRANT_TABLE, {**self._parameters, "readers": readers, "writers": writers}
        )

    def create_partitions(
        self, connection: SyncExecutor, partitions: Iterable[PartitionRange]
    ) -> tuple[str, ...]:
        """Create each partition, in order; the names of those the guard created."""
        created: list[str] = []
        for partition in partitions:
            bounds = {"lower": partition.lower, "upper": partition.upper}
            parameters = {**self._parameters, "partition": sql_identifier(partition.name), **bounds}
            if connection.execute(_CREATE_RANGE_PARTITION, parameters).scalar():
                created.append(partition.name)
        return tuple(created)

    def detach_partitions(
        self, connection: SyncExecutor, names: Iterable[str], *, drop: bool
    ) -> tuple[str, ...]:
        """Detach, and with ``drop`` drop, each partition; the names of those that existed."""
        detached: list[str] = []
        for name in names:
            parameters = {**self._parameters, "partition": sql_identifier(name), "drop": drop}
            if connection.execute(_DETACH_PARTITION, parameters).scalar():
                detached.append(name)
        return tuple(detached)

    def partition_names(self, connection: SyncExecutor) -> list[str]:
        """The table's current partitions, by name."""
        return [str(row[0]) for row in connection.execute(_PARTITIONS, self._parameters)]

    @classmethod
    def listen(
        cls,
        table: Table,
        *,
        schema: str,
        scoped: ScopedTable | None,
        privileges: Mapping[str, frozenset[Privilege]],
    ) -> None:
        """Attach the Postgres-only listeners once per table.

        The table's name is validated here, when the model compiles.
        """
        if table.info.get(_REGISTERED):
            return
        table.info[_REGISTERED] = True
        if scoped is not None:
            guarded = cls(schema, table.name)
            protect = partial(guarded.protect, protection=GuardProtection.from_scoped(scoped))
            event.listen(table, "before_create", _postgres_only(_open_hatch))
            event.listen(table, "after_create", _postgres_only(protect))
            return
        if any(privileges.values()):
            readers, writers = GuardProtection.group_privilege_names(privileges)
            grant = partial(cls(schema, table.name).grant, readers=readers, writers=writers)
            event.listen(table, "after_create", _postgres_only(grant))

    @property
    def _parameters(self) -> dict[str, str]:
        return {"schema": self.schema, "table": self.name}


def expected_policies(privilege_names: Iterable[str]) -> frozenset[str]:
    """The policy names the guard creates for ``privilege_names``.

    ``loom_select`` always, and ``loom_<write>`` for each write privilege.
    """
    writes = {f"loom_{name.lower()}" for name in privilege_names if name != Privilege.SELECT.value}
    return frozenset({"loom_select", *writes})


def validate_timeout(value: str) -> str:
    """Accept a Postgres duration literal such as ``5s``, ``250ms`` or ``2min``."""
    if not _TIMEOUT.fullmatch(value):
        raise InvalidValue("timeout must be a Postgres duration like '5s'")
    return value


def check_dialect(
    dialect: str,
    names: Collection[str],
    *,
    allow_unprotected: bool,
    path: str,
) -> tuple[str, ...]:
    """Return the scoped table names a non-Postgres dialect leaves unprotected, or raise.

    Args:
        dialect: The engine's dialect name.
        names: The scoped tables' names.
        allow_unprotected: The store's ``schema.allow_unprotected_dialect``.
        path: Dotted path of the store's section, which the message names.

    Raises:
        ConfigError: When scoped tables exist on a non-Postgres dialect and the
            product did not opt in with ``allow_unprotected_dialect``.
    """
    if dialect == POSTGRES_DIALECT or not names:
        return ()
    ordered = tuple(sorted(names))
    if not allow_unprotected:
        raise ConfigError(
            f"dialect {dialect!r} cannot protect scoped tables {', '.join(ordered)}; "
            f"set {path}.schema.allow_unprotected_dialect: true only for tests"
        )
    return ordered


def _open_hatch(connection: Connection) -> None:
    """Open the guard's hatch before a scoped table is created.

    A DDL listener's call: outside ``StoreSchema.create_tables`` no ``GuardSearchPath`` is
    on the connection, so the hatch is opened without one.
    """
    connection.execute(_OPEN_HATCH)


def _postgres_only(call: Callable[[Connection], None]) -> Callable[..., None]:
    def listener(_target: Table, connection: Connection, **_: Any) -> None:
        if connection.dialect.name != POSTGRES_DIALECT:
            return
        path: GuardSearchPath | None = connection.info.get(GUARD_PATH)
        if path is None:
            call(connection)
            return
        path.put_guard_first(connection)
        call(connection)
        path.put_application_first(connection)

    return listener
