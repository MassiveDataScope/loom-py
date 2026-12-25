"""MongoDB fixtures of the ETL reads: one database per module, seeded as the Delta table."""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

import polars as pl
import pytest
from bson import Decimal128, ObjectId
from deltalake import write_deltalake
from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError

from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.core.model.types import DateTime, Numeric
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog
from loom.etl.declarative.source import FromTable
from loom.etl.engines.polars._connectors import MongoConnector
from loom.stores.mongo import MongoCollection

_URI_ENV_VAR = "LOOM_MONGO_IT_URI"
_DEFAULT_URI = "mongodb://localhost:27017/?replicaSet=rs0"

IDS = tuple(f"65f0000000000000000000a{n}" for n in range(1, 7))


class Visit(BaseModel):
    __tablename__ = "visit"
    __table__ = MongoCollection(
        rename="camel",
        field_names={"year": ("year", "model_year")},
        normalize_extended_json=True,
    )
    id: str = ColumnField(primary_key=True)
    car_name: str | None = ColumnField()
    amount: int | None = ColumnField()
    paid: bool | None = ColumnField()
    price: Decimal | None = ColumnField(Numeric(precision=12, scale=2))
    day: date | None = ColumnField()
    seen: datetime | None = ColumnField(DateTime(tz=False))
    sent: datetime | None = ColumnField(DateTime(tz=True))
    year: int | None = ColumnField()


_SCHEMA: dict[str, Any] = {
    "id": pl.String,
    "car_name": pl.String,
    "amount": pl.Int64,
    "paid": pl.Boolean,
    "price": pl.Decimal(12, 2),
    "day": pl.Date,
    "seen": pl.Datetime("us"),
    "sent": pl.Datetime("us", "UTC"),
    "year": pl.Int64,
}
_EIGHT = datetime(2024, 1, 1, 8)
_MARCH = datetime(2024, 3, 1)
_ROWS = [
    (IDS[0], "beta", 1, True, Decimal("1.50"), date(2024, 1, 1), _EIGHT, _EIGHT, 2020),
    (IDS[1], "Alpha", 2, False, Decimal("2.25"), date(2024, 3, 1), _MARCH, _MARCH, 2021),
    (IDS[2], None, None, None, None, None, None, None, 2019),
    (IDS[3], "gamma", 3, True, Decimal("10.00"), date(2024, 2, 1), _EIGHT, _EIGHT, 2022),
    (IDS[4], None, None, None, None, None, None, None, None),
    (IDS[5], "28001", 4, False, None, date(2024, 4, 1), _MARCH, _EIGHT, 2023),
]
_DOCUMENTS: list[dict[str, Any]] = [
    {
        "carName": "beta",
        "amount": 1,
        "paid": True,
        "price": Decimal128("1.50"),
        "day": datetime(2024, 1, 1),
        "seen": _EIGHT,
        "sent": _EIGHT,
        "year": 2020,
    },
    {
        "carName": "Alpha",
        "amount": 2,
        "paid": False,
        "price": Decimal128("2.25"),
        "day": "2024-03-01",
        "seen": {"$date": "2024-03-01T00:00:00Z"},
        "sent": _MARCH,
        "year": None,
        "model_year": 2021,
    },
    {"carName": None, "amount": None, "model_year": 2019},
    {
        "carName": "gamma",
        "amount": 3,
        "paid": True,
        "price": Decimal128("10.00"),
        "day": "2024-02-01",
        "seen": _EIGHT,
        "sent": _EIGHT,
        "year": 2022,
        "model_year": 1999,
    },
    {},
    {
        "carName": 28001,
        "amount": "4",
        "paid": 0,
        "day": "2024-04-01",
        "seen": "2024-03-01T00:00:00Z",
        "sent": 1704096000,
        "model_year": "2023",
    },
]


@pytest.fixture(scope="module")
def mongo_uri() -> str:
    return os.environ.get(_URI_ENV_VAR, _DEFAULT_URI)


@pytest.fixture(scope="module")
def database(mongo_uri: str) -> Iterator[Database[Any]]:
    """A database of the module's own, dropped after it."""
    with MongoClient(mongo_uri, serverSelectionTimeoutMS=2_000) as client:
        try:
            client.admin.command("ping")
        except PyMongoError as exc:
            pytest.skip(
                f"MongoDB not reachable ({type(exc).__name__}); start it with "
                "'docker compose -f docker-compose.local.yaml up -d mongo' or point "
                f"{_URI_ENV_VAR} at one"
            )
        name = f"loom_etl_{secrets.token_hex(4)}"
        try:
            yield client[name]
        finally:
            client.drop_database(name)


_ORDERS: list[dict[str, Any]] = [
    {"ref": "a", "status": "open", "total": 2},
    {"ref": "b", "status": "closed", "total": 1},
    {"ref": "c", "status": None, "total": 3},
    {"ref": "d", "total": 0},
    {"ref": "e", "status": "open", "total": None},
]


@pytest.fixture(scope="module")
def visits(database: Database[Any]) -> None:
    database["orders"].insert_many([dict(order) for order in _ORDERS])
    documents = zip(IDS, _DOCUMENTS, strict=True)
    database["visit"].insert_many([{"_id": ObjectId(key), **doc} for key, doc in documents])


@pytest.fixture(scope="module")
def connector(
    mongo_uri: str, database: Database[Any], visits: None, installed: InstalledEntryPoints
) -> MongoConnector:
    section = {"backend": "mongo", "url": mongo_uri, "database": database.name}
    config = ConfigContext.from_dict({"stores": {"default": section}}, environment="local")
    catalog = StoreCatalog.from_config(config, installed=installed)
    return MongoConnector.from_store(catalog.specs[DEFAULT_STORE])


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("lake")
    rows = [
        (*row[:7], None if row[7] is None else row[7].replace(tzinfo=UTC), row[8]) for row in _ROWS
    ]
    write_deltalake(str(root / "orders"), pl.DataFrame(_ORDERS))
    write_deltalake(str(root / "visit"), pl.DataFrame(rows, schema=_SCHEMA, orient="row"))
    return root


class Reads(Protocol):
    def __call__(self, declaration: FromTable) -> pl.DataFrame: ...


@pytest.fixture(scope="module")
def read(connector: MongoConnector) -> Reads:
    """The rows the Mongo store gives for a declaration."""

    def build(declaration: FromTable) -> pl.DataFrame:
        frame: pl.LazyFrame = connector.reader.read(declaration._to_spec("rows"), object())
        return frame.collect()

    return build
