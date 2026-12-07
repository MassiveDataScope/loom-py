"""A field that admits ``None`` stores ``None`` in Postgres; one that does not is refused."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from loom.core.command import Command
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.persistence import open_session_manager_at

pytestmark = pytest.mark.integration

_TABLE = "loom_it_nullable_gauges"


class Gauge(BaseModel):
    __tablename__ = _TABLE

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str = ColumnField(length=32)
    level: int | None = ColumnField(default=7)
    details: dict[str, bool] | None = ColumnField(default=dict)


class CreateGauge(Command, frozen=True):
    label: str
    level: int | None = None


@pytest.fixture
async def manager(pg_admin_uri: str) -> AsyncIterator[SessionManager]:
    reset_registry()
    compile_all(Gauge)
    session_manager = open_session_manager_at(
        pg_admin_uri, pool=PoolConfig(size=1, max_overflow=0, pre_ping=False)
    )
    async with session_manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield session_manager
    finally:
        async with session_manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await session_manager.close()
        reset_registry()


class TestNullableColumns:
    async def test_an_optional_field_left_as_none_is_stored_and_read_back(
        self,
        manager: SessionManager,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        repo: SQLAlchemyRepository[Gauge, int] = SQLAlchemyRepository(
            session_manager=manager,
            model=Gauge,
            cursor_codec=ephemeral_cursor_codec,
        )

        created = await repo.create(make(CreateGauge, label="idle"))
        stored = await repo.get_by_id(created.id)

        assert stored is not None
        assert (stored.label, stored.level) == ("idle", None)

    @pytest.mark.parametrize("column", ["level", "details"], ids=["scalar", "json"])
    async def test_create_object_binds_explicit_none_on_flush(
        self, manager: SessionManager, ephemeral_cursor_codec: CursorCodec, column: str
    ) -> None:
        repository = SQLAlchemyRepository(manager, Gauge, cursor_codec=ephemeral_cursor_codec)
        obj = repository.create_object({"label": "idle", column: None})
        assert getattr(obj, column) is None

        async with manager.operation_session(write=True) as session:
            session.add(obj)
            await session.flush()
            condition = text(f"SELECT {column} IS NULL FROM {_TABLE} WHERE id = :id")
            assert await session.scalar(condition, {"id": obj.id}) is True

    async def test_G2c_explicit_json_null_is_sql_null(
        self, manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repository = SQLAlchemyRepository(
            session_manager=manager, model=Gauge, cursor_codec=ephemeral_cursor_codec
        )
        created = await repository.create({"label": "idle", "details": {"valid": True}})

        await repository.update(created.id, {"details": None})
        async with manager.engine.connect() as connection:
            condition = text(f"SELECT details IS NULL FROM {_TABLE} WHERE id = :id")
            assert await connection.scalar(condition, {"id": created.id}) is True

    async def test_a_field_that_does_not_admit_none_is_not_null_in_the_database(
        self,
        manager: SessionManager,
    ) -> None:
        statement = text(f"INSERT INTO {_TABLE} (label) VALUES (NULL)")
        async with manager.engine.connect() as conn:
            with pytest.raises(IntegrityError):
                await conn.execute(statement)
