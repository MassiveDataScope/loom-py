from __future__ import annotations

from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest
from sqlalchemy import LargeBinary, MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import INET
from sqlalchemy.schema import CreateTable

from loom.core.model import BaseModel, Bytes, ColumnField, ModelDeclaration, Postgres
from loom.core.model.types import Integer
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import SqlCompilation, compile_all, get_metadata, reset_registry
from loom.testing import make


class Device(BaseModel):
    __tablename__ = "devices"
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    fingerprint: bytes = ColumnField(Bytes)
    address: str = ColumnField(Postgres.INET)
    inferred: bytes | None = None


class DeviceInput(msgspec.Struct):
    fingerprint: bytes
    address: str


class TestBinaryAndNetworkTypes:
    def test_bytes_compiles_to_large_binary_and_inet_to_the_postgres_inet_type(self) -> None:
        metadata = MetaData()

        compile_all(Device, metadata=metadata)

        columns = metadata.tables["devices"].c
        assert isinstance(columns.fingerprint.type, LargeBinary)
        assert isinstance(columns.address.type, INET)
        ddl = str(CreateTable(metadata.tables["devices"]).compile(dialect=postgresql.dialect()))
        assert "fingerprint BYTEA NOT NULL" in ddl
        assert "address INET NOT NULL" in ddl

    def test_a_bytes_annotation_is_inferred_as_bytes(self) -> None:
        assert make(ModelDeclaration, model=Device).column_fields["inferred"].column_type == Bytes


@pytest.fixture
def shared_registry() -> Iterator[None]:
    """Compile into the registry repositories read, and leave it empty for the next test."""
    reset_registry()
    yield
    reset_registry()


class TestBinaryValueRoundTrip:
    @pytest.mark.usefixtures("shared_registry")
    def test_bytes_reach_the_column_as_bytes_not_base64(
        self, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        compile_all(Device)
        repository: SQLAlchemyRepository[Device, int] = SQLAlchemyRepository(
            session_manager=cast(
                Any, SimpleNamespace(compilation=SqlCompilation.for_metadata(get_metadata()))
            ),
            model=Device,
            cursor_codec=ephemeral_cursor_codec,
        )

        row = repository.create_object(DeviceInput(fingerprint=b"\x00\xff", address="10.0.0.1"))

        assert row.fingerprint == b"\x00\xff"
        assert row.address == "10.0.0.1"
