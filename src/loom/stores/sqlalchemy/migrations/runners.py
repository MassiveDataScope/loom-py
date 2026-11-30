"""Alembic runners for the structural and the data tree of a row-scoped schema.

Both runners are called from the environment loom ships, through
``AsyncConnection.run_sync``, so they receive a synchronous connection. The
structural tree acts as the owner through the migrator; the data tree acts as
a declared bypass user and never switches role. They share one advisory lock
per schema with the bootstrap and ``create_schema``, taken after the lock
timeout is set; the guard's revision is checked before any guard call, every
guard call resolves the guard first, and every revision closes with the
guard's assertion.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection, Iterator, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext, MigrationInfo
from alembic.script import Script, ScriptDirectory
from alembic.util.exc import CommandError
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model.audited import AuditedTables
from loom.core.model.scoped import registered_model_tables
from loom.core.schema_names import SchemaNames
from loom.stores.sqlalchemy.engine import create_store_engine
from loom.stores.sqlalchemy.migrations.hook import scope_protection_hook
from loom.stores.sqlalchemy.rls.audit import present_audited, reconcile_audited
from loom.stores.sqlalchemy.rls.config import BootstrapConfig
from loom.stores.sqlalchemy.rls.guard_manifest import required_guard_revision
from loom.stores.sqlalchemy.rls.integrity import require_guard_revision_sync
from loom.stores.sqlalchemy.scoped_ddl import (
    ASSERT_SCHEMA,
    GUARD_FIRST,
    LANDING,
    LOCK_TIMEOUT,
    validate_timeout,
)

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig
    from loom.stores.sqlalchemy.alembic import StoreSchema

IncludeObject = Callable[[Any, "str | None", str, bool, Any], bool]
VersionApply = Callable[[MigrationContext, MigrationInfo, Collection[Any], Mapping[str, Any]], None]

DATA_TREE: Final = "data"
STRUCTURAL_TREE: Final = "structural"
READ_ONLY: Final = "loom.read_only"
SCRIPT_LOCATION: Final = "script_location"
GUARD_SQLSTATE: Final = "LG002"

LOCK: Final = "SELECT pg_advisory_lock(hashtextextended('loom.schema:' || :schema, 0))"
UNLOCK: Final = "SELECT pg_advisory_unlock(hashtextextended('loom.schema:' || :schema, 0))"
BYPASS_SELF: Final = "SELECT current_user, rolbypassrls FROM pg_roles WHERE rolname = current_user"
PREPARE_VERSION_TABLES: Final = "SELECT prepare_version_tables()"
REGISTERED_TABLES: Final = "SELECT registered_tables()"
PARTITION_PARENTS: Final = (
    "SELECT c.relname, p.relname AS parent FROM pg_inherits i "
    "JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent "
    "JOIN pg_namespace n ON n.oid = p.relnamespace WHERE n.nspname = :schema"
)
SET_TIMEOUTS: Final = (
    "SELECT set_config('lock_timeout', :lock, true), "
    "set_config('statement_timeout', :statement, true)"
)
_LOCK: Final = text(LOCK)
_UNLOCK: Final = text(UNLOCK)
_LANDING: Final = text(LANDING)
_BYPASS_SELF: Final = text(BYPASS_SELF)
_PREPARE_VERSION_TABLES: Final = text(PREPARE_VERSION_TABLES)
_REGISTERED_TABLES: Final = text(REGISTERED_TABLES)
_PARTITION_PARENTS: Final = text(PARTITION_PARENTS)
_ASSERT_SCHEMA: Final = text(ASSERT_SCHEMA)
_GUARD_FIRST: Final = text(GUARD_FIRST)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_SET_TIMEOUTS: Final = text(SET_TIMEOUTS)
_URL_OPTION: Final = "sqlalchemy.url"


def alembic_config(script_location: str, url: str) -> Config:
    """Build a programmatic Alembic configuration for one tree.

    A script location whose last path element is ``data`` is the data tree;
    anything else is the structural tree. The URL may be ``postgresql+asyncpg``.
    """
    config = Config()
    config.set_main_option(SCRIPT_LOCATION, script_location)
    config.set_main_option(_URL_OPTION, url.replace("%", "%%"))
    config.attributes["tree"] = (
        DATA_TREE if Path(script_location).name == DATA_TREE else STRUCTURAL_TREE
    )
    return config


def migration_database(config: Config, schema: StoreSchema) -> DatabaseConfig:
    """The store section of *schema* at the URL *config* records as ``sqlalchemy.url``.

    Raises:
        ConfigError: When ``sqlalchemy.url`` is missing or empty, or the URL does
            not fit the section (a timeout on a URL that is not asyncpg).
    """
    url = config.get_main_option(_URL_OPTION)
    if not url:
        raise ConfigError(f"set {_URL_OPTION} in the Alembic configuration")
    try:
        return schema.database.with_url(url.replace("%%", "%"))
    except InvalidValue as exc:
        raise ConfigError(f"{_URL_OPTION}: {exc}") from exc


def run_migrations(
    connection: Connection,
    schema: StoreSchema,
    *,
    lock_timeout: str = "5s",
    statement_timeout: str = "60s",
) -> None:
    """Run the structural tree as the owner, one transaction per revision.

    Afterwards the audited tables are reconciled with the guard in one more
    transaction (``reconcile_audited``), closed by the guard's assertion.
    """
    from alembic import context

    bootstrap = _require_bootstrap(schema)
    schema_name, owner, names = bootstrap.schema, bootstrap.roles.owner, bootstrap.names
    read_only = bool(context.config.attributes.get(READ_ONLY))
    _reject_revisions(context.config, data_tree=False)
    require_landing(connection, owner, schema_name)
    minimum = required_guard_revision(bool(schema.audited))
    require_guard_revision_sync(connection, names.guard, minimum=minimum)
    if read_only:
        connection.commit()
    else:
        lock_schema(connection, schema_name, lock_timeout)
    try:
        if not read_only:
            connection.execute(_GUARD_FIRST, _guard(names.guard))
            connection.execute(_PREPARE_VERSION_TABLES)
        connection.commit()
        _install_timeouts(connection, lock_timeout, statement_timeout)
        context.configure(
            connection=connection,
            target_metadata=schema.metadata,
            transaction_per_migration=True,
            compare_type=True,
            version_table=names.version_table,
            version_table_schema=schema_name,
            include_object=include_object_for(names),
            process_revision_directives=scope_protection_hook(schema),
            on_version_apply=_close_revision(
                names.guard, schema_name, schema.recording_audit_tables, read_only=read_only
            ),
            loom_guard=names.guard,
        )
        context.run_migrations()
        if not read_only:
            _reconcile_audit(connection, schema, schema_name, names.guard)
    finally:
        if not read_only:
            _unlock(connection, schema_name)


def _reconcile_audit(
    connection: Connection, schema: StoreSchema, schema_name: str, guard: str
) -> None:
    connection.commit()
    _reconcile_present(connection, schema_name, guard, schema.recording_audit_tables)
    connection.execute(_ASSERT_SCHEMA)
    connection.commit()


def _reconcile_present(
    connection: Connection, schema: str, guard: str, audited: AuditedTables
) -> None:
    """Reconcile the declared audited tables that exist now, in the caller's transaction.

    A declared table no revision has created yet (an autogenerate run on an
    empty schema, or an earlier revision) waits for the revision that does.
    """
    connection.execute(_GUARD_FIRST, _guard(guard))
    present = present_audited(connection, schema, audited)
    reconcile_audited(connection, schema=schema, guard=guard, declared=present)


def run_data_migrations(
    connection: Connection,
    schema: StoreSchema,
    *,
    lock_timeout: str = "5s",
    statement_timeout: str = "60s",
) -> None:
    """Run the data tree as a declared bypass user; the structural tree must be at head.

    No closing assertion: the bypass user has no access to the guard and no
    ``CREATE`` on the schema, so a data revision cannot change the schema.
    """
    from alembic import context

    bootstrap = _require_bootstrap(schema)
    schema_name, names = bootstrap.schema, bootstrap.names
    _reject_revisions(context.config, data_tree=True)
    _require_bypass(connection, schema)
    lock_schema(connection, schema_name, lock_timeout)
    try:
        _require_structural_head(connection, context.config, schema_name, names)
        connection.commit()
        _install_timeouts(connection, lock_timeout, statement_timeout)
        context.configure(
            connection=connection,
            transaction_per_migration=True,
            version_table=names.data_version_table,
            version_table_schema=schema_name,
        )
        context.run_migrations()
    finally:
        _unlock(connection, schema_name)


def check(config: Config, schema: StoreSchema) -> None:
    """Fail when the models, the database or the guard registry disagree.

    Tables and columns are compared by Alembic's autogenerate; the registry is
    compared against the application's scoped tables. Partitions are in
    neither: :func:`include_object_for` keeps autogenerate away from tables the
    models do not declare, and a registered partition of a partitioned scoped
    table is not registry drift. Policy and privilege drift belong to
    ``verify``. Call it from a thread without a running loop.

    Raises:
        ConfigError: Naming the first drift found.
    """
    config.attributes[READ_ONLY] = True
    try:
        command.check(config)
    except CommandError as exc:
        raise ConfigError(f"schema drift: {exc}") from exc
    except DBAPIError as exc:
        if _sqlstate(exc) != GUARD_SQLSTATE:
            raise
        raise ConfigError(f"guard assertion failed: {exc.orig}") from exc
    asyncio.run(_registry_drift(config, schema))


def _sqlstate(exc: DBAPIError) -> str | None:
    original = exc.orig
    return getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)


async def _registry_drift(config: Config, schema: StoreSchema) -> None:
    bootstrap = _require_bootstrap(schema)
    engine = create_store_engine(migration_database(config, schema), poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            await connection.execute(_GUARD_FIRST, _guard(bootstrap.names.guard))
            rows = await connection.execute(_REGISTERED_TABLES)
            names = [str(row[0]) for row in rows]
            parents = await connection.execute(_PARTITION_PARENTS, {"schema": bootstrap.schema})
            partitions = {str(row.relname): str(row.parent) for row in parents}
    finally:
        await engine.dispose()
    expected = {table.name for table in schema.scoped.values()}
    registered = registered_model_tables(
        {name: partitions.get(name) for name in names}, schema.scoped.values()
    )
    if registered != expected:
        missing = sorted(expected - registered)
        extra = sorted(registered - expected)
        raise ConfigError(
            f"registry drift in {bootstrap.names.guard}: missing {missing}, unexpected {extra}"
        )


def _require_bootstrap(schema: StoreSchema) -> BootstrapConfig:
    bootstrap = schema.require_bootstrap("migrations")
    try:
        return bootstrap.validated()
    except ValueError as exc:
        raise ConfigError(f"{schema.path}.schema: {exc}") from exc


def _reject_revisions(config: Config, *, data_tree: bool) -> None:
    for script in _revisions(config):
        flagged = bool(getattr(script.module, "data_migration", False))
        if flagged and not data_tree:
            raise ConfigError(
                f"revision {script.revision} sets data_migration = True but lives in the "
                "structural tree: move it to alembic/data"
            )
        if data_tree and not flagged:
            raise ConfigError(
                f"revision {script.revision} lives in the data tree without data_migration = True"
            )


def _revisions(config: Config) -> Iterator[Script]:
    yield from ScriptDirectory.from_config(config).walk_revisions()


def require_landing(connection: Connection, owner: str, schema: str) -> None:
    """Refuse a migrator that does not act as ``owner`` inside ``schema``.

    Raises:
        ConfigError: Naming what the migrator found and to run ``apply_bootstrap``.
    """
    row = connection.execute(_LANDING).one()
    if row[0] != owner or row[1] != schema:
        raise ConfigError(
            f"the migrator must act as {owner!r} inside schema {schema!r}, "
            f"found {row[0]!r} in {row[1]!r}: run apply_bootstrap"
        )


def _require_bypass(connection: Connection, schema: StoreSchema) -> None:
    user, bypass = connection.execute(_BYPASS_SELF).one()
    users = schema.bootstrap.database_users if schema.bootstrap else {}
    declared = users.get(str(user))
    if not bypass or declared is None or declared.access != "bypass":
        raise ConfigError(
            f"data migrations run as a declared bypass user; {user!r} is not one: "
            'connect with the URL of a database user declared with access="bypass"'
        )


def _require_structural_head(
    connection: Connection, config: Config, schema: str, names: SchemaNames
) -> None:
    location = Path(str(config.get_main_option(SCRIPT_LOCATION)))
    structural = Config()
    structural.set_main_option(SCRIPT_LOCATION, str(location.parent))
    heads = set(ScriptDirectory.from_config(structural).get_heads())
    applied = set(
        MigrationContext.configure(
            connection,
            opts={"version_table": names.version_table, "version_table_schema": schema},
        ).get_current_heads()
    )
    if heads != applied:
        raise ConfigError(
            "the structural tree must be at head before data migrations: "
            f"heads {sorted(heads)}, applied {sorted(applied)}"
        )


def lock_schema(connection: Connection, schema: str, lock_timeout: str) -> None:
    """Take the schema's session advisory lock, waiting at most ``lock_timeout``."""
    connection.execute(_LOCK_TIMEOUT, {"lock": validate_timeout(lock_timeout)})
    connection.execute(_LOCK, {"schema": schema})


def _unlock(connection: Connection, schema: str) -> None:
    connection.rollback()
    connection.execute(_UNLOCK, {"schema": schema})
    connection.commit()


def _install_timeouts(connection: Connection, lock_timeout: str, statement_timeout: str) -> None:
    timeouts = {
        "lock": validate_timeout(lock_timeout),
        "statement": validate_timeout(statement_timeout),
    }

    def on_begin(conn: Connection) -> None:
        conn.execute(_SET_TIMEOUTS, timeouts)

    event.listen(connection, "begin", on_begin)


def assert_revision(connection: Connection, guard: str) -> None:
    """Run the guard's assertion, resolving the guard before the application schema."""
    connection.execute(_GUARD_FIRST, _guard(guard))
    connection.execute(_ASSERT_SCHEMA)


def _guard(guard: str) -> dict[str, str]:
    return {"guard": guard}


def _close_revision(
    guard: str, schema: str, audited: AuditedTables, *, read_only: bool
) -> VersionApply:
    """Audit the tables a revision created, then assert, before the revision commits.

    Each structural revision commits on its own: a table it creates gets its
    audit trigger in the same transaction, so no committed state has an
    audited table without one. The run's last reconciliation still handles
    markers added or removed with no revision.
    """

    def on_version_apply(
        ctx: MigrationContext,
        step: MigrationInfo,
        heads: Collection[Any],
        run_args: Mapping[str, Any],
    ) -> None:
        del step, heads, run_args
        connection = ctx.connection
        if connection is None:
            return
        if audited and not read_only:
            _reconcile_present(connection, schema, guard, audited)
        assert_revision(connection, guard)

    return on_version_apply


def include_object_for(names: SchemaNames) -> IncludeObject:
    """Leave version tables alone and never autogenerate the drop of an undeclared table.

    A table the database has and the models do not may be one discovery
    missed, or a partition of a partitioned scoped table, which the guard
    creates and the models never declare; dropping it is written by hand, or
    by ``op.detach_range_partitions``, never generated.
    """
    version_tables = {names.version_table, names.data_version_table}

    def include_object(
        _obj: Any, name: str | None, type_: str, reflected: bool, compare_to: Any
    ) -> bool:
        if type_ != "table":
            return True
        if name in version_tables:
            return False
        return not (reflected and compare_to is None)

    return include_object
