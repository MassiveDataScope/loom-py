"""Postgres over ADBC: the loader of the island that opens the driver connection.

Importing this package loads no SDK; the connection is opened by
:mod:`loom.connections.postgres.client`, loaded with :func:`postgres_island`.
"""

from __future__ import annotations

from loom.connections.postgres.loader import PostgresIsland, postgres_island

__all__ = ["PostgresIsland", "postgres_island"]
