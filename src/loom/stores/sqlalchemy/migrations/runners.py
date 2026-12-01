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
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import Script, ScriptDirectory
from alembic.util.exc import CommandError
from sqlalchemy import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.schema_names import SchemaNames
from loom.stores.sqlalchemy.engine import create_store_engine
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig
    from loom.stores.sqlalchemy.alembic import StoreSchema

IncludeObject = Callable[[Any, "str | None", str, bool, Any], bool]

DATA_TREE: Final = "data"
STRUCTURAL_TREE: Final = "structural"
READ_ONLY: Final = "loom.read_only"
SCRIPT_LOCATION: Final = "script_location"
GUARD_SQLSTATE: Final = "LG002"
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
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT,
    statement_timeout: str = DEFAULT_STATEMENT_TIMEOUT,
) -> None:
    """Run the structural tree as the owner, one transaction per revision.

    Afterwards the audited tables are reconciled with the guard in one more
    transaction (``reconcile_audited``), closed by the guard's assertion.
    The session commits right before ``context.configure``, with no statement
    between them, because Alembic records at configure time whether a
    transaction is open and a run that finds one does not commit each
    revision on its own. The timeouts are registered while the landing
    transaction is still open, so the lock and the version-table preparation
    run in it untouched, and every later transaction, the unlock's included,
    gets them.
    """
    from alembic import context

    read_only = bool(context.config.attributes.get(READ_ONLY))
    guard = SchemaGuard.from_store(schema, read_only=read_only)
    names = guard.bootstrap.names
    _reject_revisions(context.config, data_tree=False)
    guard.require_migrator(connection)
    session = MigrationSession(connection, guard.schema, lock_timeout, statement_timeout)
    lock = nullcontext() if read_only else session.schema_lock()
    with session.timeouts(), lock, guard.guarded_run(session):
        session.commit()
        context.configure(
            connection=connection,
            target_metadata=schema.metadata,
            transaction_per_migration=True,
            compare_type=True,
            version_table=names.version_table,
            version_table_schema=guard.schema,
            include_object=include_object_for(names),
            **guard.alembic_options,
        )
        context.run_migrations()


def run_data_migrations(
    connection: Connection,
    schema: StoreSchema,
    *,
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT,
    statement_timeout: str = DEFAULT_STATEMENT_TIMEOUT,
) -> None:
    """Run the data tree as a declared bypass user; the structural tree must be at head.

    No closing assertion: the bypass user has no access to the guard and no
    ``CREATE`` on the schema, so a data revision cannot change the schema.
    Commits and timeouts follow :func:`run_migrations`.
    """
    from alembic import context

    guard = SchemaGuard.from_store(schema, read_only=False)
    names = guard.bootstrap.names
    _reject_revisions(context.config, data_tree=True)
    guard.require_bypass(connection)
    session = MigrationSession(connection, guard.schema, lock_timeout, statement_timeout)
    with session.timeouts(), session.schema_lock():
        _require_structural_head(connection, context.config, guard.schema, names)
        session.commit()
        context.configure(
            connection=connection,
            transaction_per_migration=True,
            version_table=names.data_version_table,
            version_table_schema=guard.schema,
        )
        context.run_migrations()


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
    guard = SchemaGuard.from_store(schema, read_only=True)
    config.attributes[READ_ONLY] = True
    try:
        command.check(config)
    except CommandError as exc:
        raise ConfigError(f"schema drift: {exc}") from exc
    except DBAPIError as exc:
        if _sqlstate(exc) != GUARD_SQLSTATE:
            raise
        raise ConfigError(f"guard assertion failed: {exc.orig}") from exc
    asyncio.run(_registry_drift(config, schema, guard))


def _sqlstate(exc: DBAPIError) -> str | None:
    original = exc.orig
    return getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)


async def _registry_drift(config: Config, schema: StoreSchema, guard: SchemaGuard) -> None:
    engine = create_store_engine(migration_database(config, schema), poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            await guard.require_matching_registry(connection)
    finally:
        await engine.dispose()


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
