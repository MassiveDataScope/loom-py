"""The body of the ``env.py`` loom ships, the Alembic configuration it reads, and ``check``.

Each script directory's ``env.py`` is one call to :func:`run_alembic_env`
with the kind of revisions it holds. The store comes from
``config.attributes[STORE_SCHEMA]`` or from the ``-x config=<path>`` files
(:meth:`~loom.stores.sqlalchemy.alembic.StoreSchema.from_alembic_config`), and
the run connects with the store section at ``sqlalchemy.url``
(:meth:`~loom.stores.sqlalchemy.alembic.StoreSchema.migration_database`).
"""

from __future__ import annotations

import asyncio
from typing import Final

from alembic import command, context
from alembic.config import Config
from alembic.util.exc import CommandError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.alembic import SQLALCHEMY_URL, StoreSchema
from loom.stores.sqlalchemy.engine import create_store_engine
from loom.stores.sqlalchemy.migrations.guard import SchemaGuard
from loom.stores.sqlalchemy.migrations.revision_line import RevisionLine

READ_ONLY: Final = "loom.read_only"
GUARD_SQLSTATE: Final = "LG002"
_SCRIPT_LOCATION: Final = "script_location"


def alembic_config(script_location: str, url: str) -> Config:
    """Build a programmatic Alembic configuration for one script directory.

    The URL may be ``postgresql+asyncpg``; its ``%`` signs are escaped for
    Alembic's ``ConfigParser``.
    """
    config = Config()
    config.set_main_option(_SCRIPT_LOCATION, script_location)
    config.set_main_option(SQLALCHEMY_URL, url.replace("%", "%%"))
    return config


def run_alembic_env(*, kind: RevisionKind = RevisionKind.STRUCTURE) -> None:
    """Run the Alembic command that loaded this ``env.py`` on the store's line of *kind*.

    A run that ``check`` started (``config.attributes[READ_ONLY]``) takes no
    lock and changes nothing.

    Raises:
        ConfigError: When the store, its URL or its guard does not allow the run.
        SystemExit: In offline mode, because the guard needs a live connection.
    """
    if context.is_offline_mode():
        raise SystemExit("offline mode is not supported: the guard needs a live connection")
    config = context.config
    schema = StoreSchema.from_alembic_config(config)
    database = schema.migration_database(config)
    line = RevisionLine.from_store(schema, kind, read_only=bool(config.attributes.get(READ_ONLY)))
    asyncio.run(line.run_online(database))


def check(config: Config, schema: StoreSchema) -> None:
    """Fail when the models, the database or the guard registry disagree.

    Tables and columns are compared by Alembic's autogenerate; the registry is
    compared against the application's scoped tables. Partitions are in
    neither: :meth:`RevisionLine.include_object` keeps autogenerate away from
    tables the models do not declare, and a registered partition of a
    partitioned scoped table is not registry drift. Policy and privilege drift
    belong to ``verify``. Call it from a thread without a running loop.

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
    engine = create_store_engine(schema.migration_database(config), poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            await guard.require_matching_registry(connection)
    finally:
        await engine.dispose()
