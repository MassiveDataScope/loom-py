"""Creating on Postgres stores a field left at its default; a missing value names its column."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from loom.core.command import Command
from loom.core.errors import Conflict
from loom.core.model import BaseModel, ColumnFieldSpec
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from tests.helpers.persistence import open_session_manager_at

pytestmark = pytest.mark.integration


class AcmeAsset(BaseModel):
    __tablename__ = "loom_it_default_assets"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    name: str = ColumnFieldSpec.column(length=32)
    fields_present: list[str] = ColumnFieldSpec.column()


class CreateAsset(Command, frozen=True):
    name: str
    fields_present: list[str] = []


class CreateNamelessAsset(Command, frozen=True):
    fields_present: list[str] = []


@pytest.fixture
async def repo(pg_admin_uri: str) -> AsyncIterator[SQLAlchemyRepository[AcmeAsset, int]]:
    reset_registry()
    compile_all(AcmeAsset)
    manager = open_session_manager_at(
        pg_admin_uri, pool=PoolConfig(size=1, max_overflow=0, pre_ping=False)
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield SQLAlchemyRepository(
            session_manager=manager,
            model=AcmeAsset,
            cursor_codec=CursorCodec(signing="ephemeral"),
        )
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()


class TestCreateKeepsFieldDefaults:
    async def test_create_stores_a_field_left_at_its_default(
        self, repo: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await repo.create(CreateAsset(name="a"))

        assert created.fields_present == []

    async def test_create_many_stores_a_field_left_at_its_default_in_every_row(
        self, repo: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await repo.create_many([CreateAsset(name="a"), CreateAsset(name="b")])

        assert [row.fields_present for row in created] == [[], []]


class TestNotNullViolationNamesItsColumn:
    async def test_create_names_the_column_that_is_required(
        self, repo: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        with pytest.raises(Conflict, match=r"^A required field is missing \(name\)\.$"):
            await repo.create(CreateNamelessAsset())
