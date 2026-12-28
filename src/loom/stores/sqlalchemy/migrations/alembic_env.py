"""The Alembic configuration loom builds for one script directory.

Each script directory's ``env.py`` is one call to
:meth:`RevisionLine.run_alembic_env
<loom.stores.sqlalchemy.migrations.revision_line.RevisionLine.run_alembic_env>`
with the kind of revisions it holds. The store comes from
``config.attributes[AlembicAttribute.STORE_SCHEMA]`` or from the
``-x config=<path>`` files
(:meth:`~loom.stores.sqlalchemy.alembic.StoreSchema.from_alembic_config`), and
the run connects with the store section at ``sqlalchemy.url``
(:meth:`~loom.stores.sqlalchemy.alembic.StoreSchema.migration_database`).
``alembic_config`` builds Alembic's ``Config`` from a script directory and a URL.
"""

from __future__ import annotations

from typing import Final

from alembic.config import Config

from loom.stores.sqlalchemy.alembic import SQLALCHEMY_URL

_SCRIPT_LOCATION: Final = "script_location"


def alembic_config(script_location: str, url: str) -> Config:
    """Build a programmatic Alembic configuration for one script directory.

    The URL may be ``postgresql+asyncpg``. The ``%`` signs of both are escaped
    for Alembic's ``ConfigParser``.
    """
    config = Config()
    config.set_main_option(_SCRIPT_LOCATION, script_location.replace("%", "%%"))
    config.set_main_option(SQLALCHEMY_URL, url.replace("%", "%%"))
    return config
