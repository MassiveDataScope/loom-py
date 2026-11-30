"""QuerySpec filter values against Postgres: each compares with what the write stored."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, time, timedelta, timezone
from enum import Enum
from typing import Any
from uuid import UUID

import msgspec
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.command import Command
from loom.core.errors import BoundaryValidationError
from loom.core.model import BaseModel, ColumnField, ColumnType, Postgres, String
from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.query import FilterGroup, FilterOp, FilterSpec, QuerySpec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make

pytestmark = pytest.mark.integration


class Shade(Enum):
    LIGHT = "light"
    DARK = "dark"


class Sample(BaseModel):
    __tablename__ = "loom_it_typed_filter_samples"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    shade: Shade = ColumnField(String(16))
    seen_at: datetime = ColumnField()
    ref: UUID = ColumnField(Postgres.UUID)
    inferred_ref: UUID = ColumnField()
    due_on: date = ColumnField()
    opens_at: time = ColumnField()
    closes_at: time = ColumnField(ColumnType("Time", kwargs={"timezone": True}))


class CreateSample(Command, frozen=True):
    shade: Shade
    seen_at: datetime
    ref: UUID
    inferred_ref: UUID
    due_on: date
    opens_at: time
    closes_at: time


_FIRST = CreateSample(
    shade=Shade.DARK,
    seen_at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    ref=UUID("6f1c1e0e-7a1b-4c1e-9d1e-1b2c3d4e5f60"),
    inferred_ref=UUID("6f1c1e0e-7a1b-4c1e-9d1e-1b2c3d4e5f60"),
    due_on=date(2026, 1, 2),
    opens_at=time(8, 30),
    closes_at=time(18, 0, tzinfo=timezone(timedelta(hours=2))),
)
_SECOND = CreateSample(
    shade=Shade.LIGHT,
    seen_at=datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC),
    ref=UUID("0b9d2f1c-1111-4c1e-9d1e-1b2c3d4e5f60"),
    inferred_ref=UUID("0b9d2f1c-1111-4c1e-9d1e-1b2c3d4e5f60"),
    due_on=date(2026, 2, 3),
    opens_at=time(17, 0),
    closes_at=time(23, 0, tzinfo=UTC),
)


@pytest.fixture
async def repo(pg_admin_uri: str) -> AsyncIterator[SQLAlchemyRepository[Sample, int]]:
    reset_registry()
    compile_all(Sample)
    manager = SessionManager(
        DatabaseConfig(url=Dsn(pg_admin_uri)),
        pool_size=1,
        max_overflow=0,
        pool_pre_ping=False,
        store=DEFAULT_STORE,
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield SQLAlchemyRepository(
            session_manager=manager, model=Sample, cursor_codec=CursorCodec(signing="ephemeral")
        )
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()


class TestTypedFilters:
    @pytest.mark.parametrize(
        ("field", "op", "value"),
        [
            ("shade", FilterOp.EQ, Shade.DARK),
            ("seen_at", FilterOp.LTE, datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)),
            ("ref", FilterOp.EQ, UUID("6f1c1e0e-7a1b-4c1e-9d1e-1b2c3d4e5f60")),
            ("inferred_ref", FilterOp.EQ, UUID("6f1c1e0e-7a1b-4c1e-9d1e-1b2c3d4e5f60")),
            ("due_on", FilterOp.LT, date(2026, 2, 1)),
            ("opens_at", FilterOp.EQ, time(8, 30)),
            ("closes_at", FilterOp.EQ, time(18, 0, tzinfo=timezone(timedelta(hours=2)))),
        ],
    )
    async def test_a_typed_filter_value_selects_the_row_written_with_it(
        self, repo: SQLAlchemyRepository[Sample, int], field: str, op: FilterOp, value: Any
    ) -> None:
        first = await repo.create(_FIRST)
        await repo.create(_SECOND)

        page = await repo.list_with_query(
            make(
                QuerySpec,
                filters=FilterGroup(filters=(FilterSpec(field=field, op=op, value=value),)),
            )
        )

        assert [item.id for item in page.items] == [first.id]

    async def test_date_and_time_values_read_back_as_written(
        self,
        repo: SQLAlchemyRepository[Sample, int],
    ) -> None:
        created = await repo.create(_FIRST)

        stored = await repo.get_by_id(created.id)

        assert stored is not None
        assert (stored.due_on, stored.opens_at) == (_FIRST.due_on, _FIRST.opens_at)

    async def test_an_undeclared_uuid_is_a_native_uuid_column_read_back_as_written(
        self, repo: SQLAlchemyRepository[Sample, int], pg_admin_uri: str
    ) -> None:
        created = await repo.create(_FIRST)

        stored = await repo.get_by_id(created.id)
        engine = create_async_engine(pg_admin_uri, poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                column_type = await conn.scalar(
                    text(
                        "SELECT data_type FROM information_schema.columns"
                        " WHERE table_name = :table AND column_name = 'inferred_ref'"
                    ),
                    {"table": Sample.__tablename__},
                )
        finally:
            await engine.dispose()

        assert stored is not None
        assert stored.inferred_ref == _FIRST.inferred_ref
        assert column_type == "uuid"

    async def test_a_time_with_time_zone_column_keeps_the_offset(
        self,
        repo: SQLAlchemyRepository[Sample, int],
    ) -> None:
        created = await repo.create(_FIRST)

        stored = await repo.get_by_id(created.id)

        assert stored is not None
        assert stored.closes_at.utcoffset() == timedelta(hours=2)
        assert stored.closes_at == _FIRST.closes_at

    async def test_a_naive_time_for_a_time_with_time_zone_column_is_refused(
        self,
        repo: SQLAlchemyRepository[Sample, int],
    ) -> None:
        naive = msgspec.structs.replace(_FIRST, closes_at=time(18, 0))

        with pytest.raises(
            BoundaryValidationError, match="closes_at: time must carry a UTC offset"
        ) as caught:
            await repo.create(naive)

        assert caught.value.code == "boundary_validation"
