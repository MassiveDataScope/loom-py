from __future__ import annotations

from typing import Annotated

import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from loom.core.model import BaseModel, ColumnField, Integer, Postgres, Real
from loom.stores.sqlalchemy.schema import compile_all


class Measurement(BaseModel):
    __tablename__ = "measurements"
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    level: Annotated[float, Real]
    samples: Annotated[list[float] | None, Postgres.ARRAY(Real)] = None


class TestRealColumns:
    @pytest.fixture
    def ddl(self) -> str:
        metadata = MetaData()
        compile_all(Measurement, metadata=metadata)
        table = CreateTable(metadata.tables["measurements"])
        return str(table.compile(dialect=postgresql.dialect()))

    @pytest.mark.parametrize("column", ["level REAL NOT NULL", "samples REAL[]"])
    def test_real_compiles_alone_and_as_an_array_item(self, ddl: str, column: str) -> None:
        assert column in ddl
