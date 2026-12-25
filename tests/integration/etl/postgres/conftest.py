"""Postgres fixtures of the ETL reads: one database per module, seeded as the Delta table."""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

import msgspec
import polars as pl
import pytest
from adbc_driver_postgresql import dbapi
from deltalake import write_deltalake
from sqlalchemy.engine import URL, make_url

from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.core.model.types import JSON, DateTime, Numeric, Postgres, String, Text, Uuid
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog
from loom.etl.declarative.source import FromTable
from loom.etl.engines.polars._postgres_connector import PostgresConnector

_URI_ENV_VAR = "LOOM_PG_IT_URI"


@dataclass(frozen=True)
class PostgresDatabase:
    """A scratch database, reached by the admin URL and by the URL a store declares."""

    url: URL

    def execute(self, *statements: str) -> None:
        """Run *statements* as the admin, each committed."""
        libpq = self.url.set(drivername="postgresql").render_as_string(hide_password=False)
        with dbapi.connect(libpq, autocommit=True) as connection, connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)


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


FIRST = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
SECOND = "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a22"


class Line(msgspec.Struct):
    sku: str
    units: int


class Sale(BaseModel):
    __tablename__ = "sale"
    id: int = ColumnField(primary_key=True)
    ref: str = ColumnField(Uuid)
    name: str = ColumnField(String(50))
    price: Decimal = ColumnField(Numeric(precision=12, scale=2))
    day: date = ColumnField()
    seen: datetime = ColumnField(DateTime(tz=False))
    sent: datetime = ColumnField(DateTime(tz=True))
    paid: bool = ColumnField()
    blob: bytes = ColumnField()
    tags: list[str] = ColumnField(Postgres.ARRAY(Text))
    line: Line = ColumnField(JSON)


_SCHEMA: dict[str, Any] = {
    "id": pl.Int64,
    "ref": pl.String,
    "name": pl.String,
    "price": pl.Decimal(12, 2),
    "day": pl.Date,
    "seen": pl.Datetime("us"),
    "sent": pl.Datetime("us", "UTC"),
    "paid": pl.Boolean,
    "blob": pl.Binary,
    "tags": pl.List(pl.String),
    "line": pl.Struct({"sku": pl.String, "units": pl.Int64}),
}
_ROWS = [
    (
        1,
        FIRST,
        "beta",
        Decimal("1.50"),
        date(2024, 1, 1),
        datetime(2024, 1, 1, 8),
        datetime(2024, 1, 1, 8, tzinfo=UTC),
        True,
        b"\x00\xff",
        ["a", None],
        {"sku": "x", "units": 2},
    ),
    (
        2,
        SECOND,
        "Alpha",
        Decimal("2.25"),
        date(2024, 3, 1),
        datetime(2024, 3, 1),
        datetime(2024, 3, 1, tzinfo=UTC),
        False,
        b"",
        [],
        {"sku": "y", "units": 0},
    ),
    (3, None, None, None, None, None, None, None, None, None, None),
]
_DDL = (
    "CREATE TABLE sale (id bigint PRIMARY KEY, ref uuid, name varchar(50), price numeric(12,2), "
    "day date, seen timestamp, sent timestamptz, paid boolean, blob bytea, tags text[], "
    "line jsonb, extra int)",
    f"""INSERT INTO sale VALUES
    (1, '{FIRST}', 'beta', 1.50, '2024-01-01', '2024-01-01 08:00', '2024-01-01 08:00+00', true,
     '\\x00ff', ARRAY['a', NULL], '{{"sku": "x", "units": 2}}', 7),
    (2, '{SECOND}', 'Alpha', 2.25, '2024-03-01', '2024-03-01', '2024-03-01+00', false,
     '\\x', ARRAY[]::text[], '{{"sku": "y", "units": 0}}', 8)""",
    "INSERT INTO sale (id) VALUES (3)",
)


class Reads(Protocol):
    def __call__(self, connector: PostgresConnector, declaration: FromTable) -> pl.DataFrame: ...


@pytest.fixture(scope="module")
def read() -> Reads:
    """The rows a connector reads for a declaration."""

    def build(connector: PostgresConnector, declaration: FromTable) -> pl.DataFrame:
        frame: pl.LazyFrame = connector.reader.read(declaration._to_spec("rows"), object())
        return frame.collect()

    return build


class Connected(Protocol):
    def __call__(self, url: URL) -> ConfigContext: ...


@pytest.fixture(scope="module")
def store_context() -> Connected:
    """A local configuration whose ``default`` store is the database at a URL."""

    def build(url: URL) -> ConfigContext:
        written = url.set(drivername="postgresql+asyncpg").render_as_string(hide_password=False)
        return ConfigContext.from_dict(
            {"stores": {"default": {"backend": "sqlalchemy", "url": written}}},
            environment="local",
        )

    return build


class Connectors(Protocol):
    def __call__(self, url: URL) -> PostgresConnector: ...


@pytest.fixture(scope="module")
def connect(store_context: Connected, installed: InstalledEntryPoints) -> Connectors:
    """The connector of the database at a URL."""

    def build(url: URL) -> PostgresConnector:
        catalog = StoreCatalog.from_config(store_context(url), installed=installed)
        return PostgresConnector(catalog.specs[DEFAULT_STORE])

    return build


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("lake")
    frame = pl.DataFrame(_ROWS, schema=_SCHEMA, orient="row")
    write_deltalake(str(root / "sale"), frame)
    return root


@pytest.fixture(scope="module")
def sales(postgres_database: PostgresDatabase) -> PostgresDatabase:
    postgres_database.execute(*_DDL)
    return postgres_database


@pytest.fixture(scope="module")
def connector(sales: PostgresDatabase, connect: Connectors) -> PostgresConnector:
    return connect(sales.url)


@pytest.fixture
def filtered_store(sales: PostgresDatabase, connect: Connectors) -> Iterator[PostgresConnector]:
    """A store whose role a row-level security policy filters."""
    role = f"reader_{secrets.token_hex(4)}"
    sales.execute(
        f"CREATE ROLE {role} LOGIN PASSWORD 'pw'",
        "CREATE TABLE guarded (id int)",
        f"GRANT SELECT ON guarded TO {role}",
        "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY none_visible ON guarded USING (false)",
    )
    yield connect(sales.url.set(username=role, password="pw"))
    sales.execute("DROP TABLE guarded", f"DROP ROLE {role}")
