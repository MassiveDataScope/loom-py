"""One store per engine behind the same upsert contract: a Delta lake and a Postgres database."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import polars as pl
import pyarrow as pa
import pytest

from loom.core.config import ConfigContext
from loom.core.errors import InvalidValue
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.engines.polars._postgres_connector import PostgresConnector
from tests.unit.etl.engines.doubles import LakeFolder

from ..conftest import PostgresDatabase


@dataclass(frozen=True)
class TableShape:
    """A table of the contract, as Delta types it and as Postgres declares it."""

    name: str
    schema: pa.Schema
    columns: str


TICKET = TableShape(
    "ticket",
    pa.schema(
        [
            ("id", pa.int64()),
            ("status", pa.string()),
            ("notes", pa.string()),
        ]
    ),
    "id bigint PRIMARY KEY, status text, notes text",
)
REQUIRED = TableShape(
    "required",
    pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("status", pa.string(), nullable=False),
        ]
    ),
    "id bigint PRIMARY KEY, status text NOT NULL",
)
CONTACT = TableShape(
    "contact",
    pa.schema(
        [
            ("contact_id", pa.int64()),
            ("profile", pa.struct([("street", pa.string()), ("zip_code", pa.string())])),
        ]
    ),
    "contact_id bigint PRIMARY KEY, profile jsonb",
)


class UpsertStore(Protocol):
    repeated_key: type[Exception]

    def create(self, shape: TableShape, *rows: Mapping[str, Any]) -> None:
        """Create the table of *shape* holding *rows*."""
        ...

    def rows(self, declaration: FromTable) -> pl.DataFrame:
        """What a step reads for *declaration*, sorted by its first column."""
        ...

    def write(self, target: IntoTable, frame: pl.LazyFrame) -> None:
        """Write *frame* into *target*."""
        ...


class DeltaStore:
    """The contract's tables in a Delta lake."""

    def __init__(self, root: Path) -> None:
        from deltalake.exceptions import DeltaError

        self.repeated_key: type[Exception] = DeltaError
        self._lake = LakeFolder(root)

    def create(self, shape: TableShape, *rows: Mapping[str, Any]) -> None:
        self._lake.seed(shape.name, pa.Table.from_pylist(list(rows), schema=shape.schema))

    def rows(self, declaration: FromTable) -> pl.DataFrame:
        frame = self._lake.reader().read(declaration._to_spec("rows"), object()).collect()
        return frame.sort(frame.columns[0])

    def write(self, target: IntoTable, frame: pl.LazyFrame) -> None:
        self._lake.writer().write(frame, target._to_spec(), object())


class PostgresStore:
    """The contract's tables in a Postgres database."""

    repeated_key: type[Exception] = InvalidValue

    def __init__(self, database: PostgresDatabase, connector: PostgresConnector) -> None:
        self._database = database
        self._connector = connector

    def create(self, shape: TableShape, *rows: Mapping[str, Any]) -> None:
        self._database.execute(
            f"DROP TABLE IF EXISTS {shape.name}",
            f"CREATE TABLE {shape.name} ({shape.columns})",
            f"INSERT INTO {shape.name} SELECT * FROM "
            f"jsonb_populate_recordset(NULL::{shape.name}, '{json.dumps(rows)}')",
        )

    def rows(self, declaration: FromTable) -> pl.DataFrame:
        frame = self._connector.reader.read(declaration._to_spec("rows"), object())
        collected = frame.collect()
        return collected.sort(collected.columns[0])

    def write(self, target: IntoTable, frame: pl.LazyFrame) -> None:
        self._connector.writer.write(frame, target._to_spec(), object())


@pytest.fixture(scope="module")
def postgres_store(
    postgres_database: PostgresDatabase, installed: InstalledEntryPoints
) -> PostgresStore:
    url = postgres_database.url.set(drivername="postgresql+asyncpg")
    section = {"backend": "sqlalchemy", "url": url.render_as_string(hide_password=False)}
    config = ConfigContext.from_dict({"stores": {"default": section}}, environment="local")
    catalog = StoreCatalog.from_config(config, installed=installed)
    return PostgresStore(postgres_database, PostgresConnector(catalog.specs[DEFAULT_STORE]))


@pytest.fixture
def delta_store(tmp_path: Path) -> DeltaStore:
    return DeltaStore(tmp_path)


@pytest.fixture(
    params=["delta_store", pytest.param("postgres_store", marks=pytest.mark.integration)]
)
def store(request: pytest.FixtureRequest) -> UpsertStore:
    return request.getfixturevalue(request.param)
