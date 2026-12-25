"""The typed way to load the ADBC island, and what the island publishes.

Importing this module loads no SDK: :func:`postgres_island` loads
:mod:`loom.connections.postgres.client` through
:func:`~loom.core.plugins.optional.import_optional`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, cast

from loom.core.plugins.optional import import_optional

if TYPE_CHECKING:
    from adbc_driver_manager import dbapi
    from sqlalchemy.engine import URL

_ISLAND = "loom.connections.postgres.client"


class PostgresIsland(Protocol):
    """What :mod:`loom.connections.postgres.client` publishes."""

    DataError: type[dbapi.DataError]
    IntegrityError: type[dbapi.IntegrityError]
    ProgrammingError: type[dbapi.ProgrammingError]

    def parse_url(self, url: str) -> URL: ...

    def connect(self, conninfo: str) -> dbapi.Connection: ...


def postgres_island() -> PostgresIsland:
    """Load the ADBC island.

    Raises:
        MissingExtraError: When the ``etl-postgres`` extra is not installed.
    """
    return cast(PostgresIsland, import_optional(_ISLAND, extra="etl-postgres"))


__all__ = ["PostgresIsland", "postgres_island"]
