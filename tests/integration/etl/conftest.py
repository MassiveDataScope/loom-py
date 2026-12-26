"""The Postgres database of the ETL integration tests."""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pytest
from adbc_driver_postgresql import dbapi
from sqlalchemy.engine import URL, make_url

_URI_ENV_VAR = "LOOM_PG_IT_URI"


@dataclass(frozen=True)
class PostgresDatabase:
    """A scratch database, reached by the admin URL and by the URL a store declares."""

    url: URL

    def execute(self, *statements: str) -> None:
        """Run *statements* as the admin, each committed."""
        with self._connect() as connection, connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)

    def query(self, statement: str) -> list[tuple[Any, ...]]:
        """The rows *statement* returns to the admin."""
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(statement)
            return cursor.fetchall()

    def versions(self, table: str) -> list[tuple[Any, ...]]:
        """The transaction that last wrote each row of *table*, by ``id``."""
        return self.query(f"SELECT id, xmin::text FROM {table} ORDER BY id")

    def _connect(self) -> dbapi.Connection:
        libpq = self.url.set(drivername="postgresql").render_as_string(hide_password=False)
        return dbapi.connect(libpq, autocommit=True)


@pytest.fixture(scope="module")
def postgres_database() -> Iterator[PostgresDatabase]:
    """A database of the module's own, dropped after it."""
    uri = os.environ.get(_URI_ENV_VAR)
    if not uri:
        pytest.skip(
            f"{_URI_ENV_VAR} is not set; start Postgres with "
            "`docker compose -f docker-compose.local.yaml up -d postgres` and export it"
        )
    admin = PostgresDatabase(make_url(uri))
    name = f"loom_etl_{secrets.token_hex(4)}"
    admin.execute(f'CREATE DATABASE "{name}"')
    try:
        yield PostgresDatabase(admin.url.set(database=name))
    finally:
        admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
