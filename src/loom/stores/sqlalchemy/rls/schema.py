"""Create an application's schema as the migrator, protected table by table."""

from __future__ import annotations

from typing import TYPE_CHECKING

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.engine import connect_store
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, check_dialect, validate_timeout

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema


async def create_schema(
    migrator_url: str, schema: StoreSchema, *, lock_timeout: str = DEFAULT_LOCK_TIMEOUT
) -> None:
    """Run ``create_all`` on the application's metadata through the migrator.

    *migrator_url* is connected with the store's driver arguments.

    On a store with a guard, :meth:`SchemaGuard.create_tables
    <loom.stores.sqlalchemy.rls.schema_guard.SchemaGuard.create_tables>` takes
    the schema's lock, checks the migrator, creates and protects every table
    and reconciles the audited ones, in one transaction.

    Raises:
        ConfigError: When *migrator_url* does not fit the store section, scoped tables
            exist on a non-Postgres dialect without the opt-out, a name the store declares
            is invalid, or the migrator does not act as the owner inside the application
            schema on a guard at a compatible revision with both its event triggers.
    """
    try:
        validate_timeout(lock_timeout)
    except ValueError as exc:
        raise ConfigError(f"create_schema: {exc}") from exc
    database = schema.database_at(migrator_url, source="migrator_url")
    check_dialect(
        database.backend_name,
        schema.scoped,
        allow_unprotected=schema.database.schema.allow_unprotected_dialect,
        path=schema.path,
    )
    async with connect_store(database) as connection, connection.begin():
        if schema.bootstrap is None:
            await connection.run_sync(schema.metadata.create_all)
        else:
            guard = SchemaGuard.from_store(schema, purpose=GuardPurpose.CREATE_SCHEMA)
            await connection.run_sync(guard.create_tables, lock_timeout)
