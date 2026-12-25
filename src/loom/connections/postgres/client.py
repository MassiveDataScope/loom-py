"""The ADBC island: the one module of loom that opens a Postgres connection through ADBC.

Loaded with :func:`~loom.connections.postgres.loader.postgres_island`.
"""

from __future__ import annotations

from adbc_driver_manager.dbapi import DataError, IntegrityError, ProgrammingError
from adbc_driver_postgresql import dbapi
from sqlalchemy.engine import URL, make_url

__all__ = ["DataError", "IntegrityError", "ProgrammingError", "connect", "parse_url"]


def parse_url(url: str) -> URL:
    """Parse a store URL as the SQLAlchemy store does."""
    return make_url(url)


def connect(conninfo: str) -> dbapi.Connection:
    """Open a connection outside autocommit, from a libpq connection string."""
    return dbapi.connect(conninfo)
