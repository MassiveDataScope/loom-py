from collections.abc import AsyncIterator
from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import MetaData, event

from loom.core.model import BaseModel, ColumnField, Numeric, Postgres
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all
from tests.helpers.persistence import open_session_manager_at


class DatedRow(BaseModel):
    __tablename__ = "loom_it_bulk_date"

    day: date = ColumnField(primary_key=True)
    label: str = ColumnField()


class NumberedDateRow(BaseModel):
    __tablename__ = "loom_it_bulk_numbered_date"

    number: int = ColumnField(primary_key=True)
    day: date = ColumnField(primary_key=True)
    label: str = ColumnField()


class PricedRow(BaseModel):
    __tablename__ = "loom_it_bulk_price"

    price: Decimal = ColumnField(Numeric(precision=12, scale=2), primary_key=True)
    label: str = ColumnField()


class AddressedRow(BaseModel):
    __tablename__ = "loom_it_bulk_address"

    address: str = ColumnField(Postgres.INET, primary_key=True)
    label: str = ColumnField()


class IndexedRow(BaseModel):
    __tablename__ = "loom_it_bulk_indexed"

    document: str = ColumnField(Postgres.TSVECTOR, primary_key=True)
    label: str = ColumnField()


@pytest.fixture
def insert_uri(request: pytest.FixtureRequest) -> str | None:
    backend, _ = request.node.callspec.params["bulk_insert"]
    return request.getfixturevalue("pg_admin_uri") if backend == "postgresql" else None


@pytest.fixture
async def bulk_insert(
    request: pytest.FixtureRequest, ephemeral_cursor_codec: CursorCodec, insert_uri: str | None
) -> AsyncIterator[tuple[SQLAlchemyRepository[Any, Any], list[str]]]:
    _, key = request.param
    model = {
        "date": DatedRow,
        "composite": NumberedDateRow,
        "numeric": PricedRow,
        "inet": AddressedRow,
        "tsvector": IndexedRow,
    }[key]
    metadata = MetaData()
    compile_all(model, metadata=metadata)
    manager = open_session_manager_at(insert_uri, metadata=metadata)
    statements: list[str] = []

    def record(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> tuple[str, Any]:
        if statement.startswith("INSERT"):
            statements.append(statement)
            if insert_uri is not None and key in {"date", "composite"}:
                statement = f"WITH inserted AS ({statement}) SELECT * FROM inserted ORDER BY day"
        return statement, parameters

    try:
        async with manager.engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        event.listen(manager.engine.sync_engine, "before_cursor_execute", record, retval=True)
        yield SQLAlchemyRepository(manager, model, cursor_codec=ephemeral_cursor_codec), statements
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(metadata.drop_all)
        await manager.close()
