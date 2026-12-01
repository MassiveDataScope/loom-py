"""The body of the ``env.py`` loom ships, the Alembic configuration it reads, and ``check``.

Each script directory's ``env.py`` is one call to :func:`run_alembic_env`
with the kind of revisions it holds. The store comes from
``config.attributes[AlembicAttribute.STORE_SCHEMA]`` or from the
``-x config=<path>`` files
(:meth:`~loom.stores.sqlalchemy.alembic.StoreSchema.from_alembic_config`), and
the run connects with the store section at ``sqlalchemy.url``
(:meth:`~loom.stores.sqlalchemy.alembic.StoreSchema.migration_database`).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Final

from alembic import command, context
from alembic.config import Config
from alembic.util.exc import CommandError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.alembic import SQLALCHEMY_URL, AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.engine import connect_store
from loom.stores.sqlalchemy.integrity import sqlstate_of
from loom.stores.sqlalchemy.migrations.guard import GUARD_SQLSTATE, SchemaGuard
from loom.stores.sqlalchemy.migrations.revision_line import RevisionLine

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig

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


def run_alembic_env(*, kind: RevisionKind) -> None:
    """Run the Alembic command that loaded this ``env.py`` on the store's line of *kind*.

    A run ``check`` started (``AlembicAttribute.READ_ONLY``) takes no lock and
    changes nothing.

    Raises:
        ConfigError: When the store, its URL or its guard does not allow the run.
        SystemExit: In offline mode, because the guard needs a live connection.
    """
    if context.is_offline_mode():
        raise SystemExit("offline mode is not supported: the guard needs a live connection")
    config = context.config
    schema = StoreSchema.from_alembic_config(config)
    database = schema.migration_database(config)
    read_only = bool(config.attributes.get(AlembicAttribute.READ_ONLY))
    asyncio.run(RevisionLine.from_store(schema, kind).run_online(database, read_only=read_only))


def check(config: Config, schema: StoreSchema) -> None:
    """Fail when the models, the database or the guard registry disagree.

    Tables and columns are compared by Alembic's autogenerate, on *schema*
    unless *config* already records one; the registry is compared against the
    application's scoped tables. Partitions are in neither:
    :meth:`RevisionLine.include_object` keeps autogenerate away from tables the
    models do not declare, and a registered partition of a partitioned scoped
    table is not registry drift. Policy and privilege drift belong to
    ``verify``. Call it from a thread without a running loop.

    Raises:
        ConfigError: Naming the first drift found.
    """
    guard = SchemaGuard.from_store(schema, read_only=True)
    config.attributes.setdefault(AlembicAttribute.STORE_SCHEMA, schema)
    config.attributes[AlembicAttribute.READ_ONLY] = True
    try:
        command.check(config)
    except CommandError as exc:
        raise ConfigError(f"schema drift: {exc}") from exc
    except DBAPIError as exc:
        if sqlstate_of(exc) != GUARD_SQLSTATE:
            raise
        raise ConfigError(f"guard assertion failed: {exc.orig}") from exc
    asyncio.run(_require_matching_registry(guard, schema.migration_database(config)))


async def _require_matching_registry(guard: SchemaGuard, database: DatabaseConfig) -> None:
    async with connect_store(database, poolclass=NullPool) as connection:
        await guard.require_matching_registry(connection)
