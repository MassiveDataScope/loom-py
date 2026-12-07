"""Creating on Postgres stores a field left at its default; a missing value names its column."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

import pytest
from sqlalchemy import MetaData

from loom.core.command import Command
from loom.core.errors import InvalidValue
from loom.core.model import BaseModel
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.capabilities import BulkCreatable, Creatable, Readable, Updatable
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from tests.helpers.persistence import open_session_manager_at
from tests.unit.core.repository.contract._doubles import AcmeContractOrder, BackendCase
from tests.unit.core.repository.contract._fixtures import stored_row as stored_row
from tests.unit.core.repository.contract.test_write import (
    TestDestinationFills as TestDestinationFills,
)
from tests.unit.core.repository.contract.test_write import (
    TestUuidIdentity as TestUuidIdentity,
)

from ._doubles import AcmeAsset

pytestmark = pytest.mark.integration


@pytest.fixture
def open_repository(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec
) -> Callable[[type[BaseModel]], AbstractAsyncContextManager[SQLAlchemyRepository[Any, Any]]]:
    @asynccontextmanager
    async def open_sql(model: type[BaseModel]) -> AsyncIterator[SQLAlchemyRepository[Any, Any]]:
        metadata = MetaData()
        compile_all(model, metadata=metadata)
        manager = open_session_manager_at(pg_admin_uri, metadata=metadata)
        try:
            async with manager.engine.begin() as conn:
                await conn.run_sync(metadata.drop_all)
                await conn.run_sync(metadata.create_all)
            yield SQLAlchemyRepository(
                session_manager=manager,
                model=model,
                cursor_codec=ephemeral_cursor_codec,
            )
        finally:
            async with manager.engine.begin() as conn:
                await conn.run_sync(metadata.drop_all)
            await manager.close()

    return open_sql


@pytest.fixture
def case(open_repository: Callable[..., AbstractAsyncContextManager[Any]]) -> BackendCase:
    return make(
        BackendCase,
        name="postgres",
        repository_factory=open_repository,
        model=AcmeContractOrder,
        capabilities=frozenset({Creatable, BulkCreatable, Readable, Updatable}),
        transactions=True,
        composite_keys=True,
        unit_of_work=lambda repo: SQLAlchemyUnitOfWork(repo.session_manager),
    )


class CreateAsset(Command, frozen=True):
    name: str
    fields_present: list[str] = []


class CreateNamelessAsset(Command, frozen=True):
    fields_present: list[str] = []


class TestCreateKeepsFieldDefaults:
    async def test_create_stores_a_field_left_at_its_default(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await asset_repository.create(CreateAsset(name="a"))

        assert created.fields_present == []

    async def test_create_many_stores_a_field_left_at_its_default_in_every_row(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await asset_repository.create_many([CreateAsset(name="a"), CreateAsset(name="b")])

        assert [row.fields_present for row in created] == [[], []]


class TestMissingRequiredColumn:
    async def test_create_names_the_column_that_is_required(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        with pytest.raises(InvalidValue, match=r"required columns missing: name$"):
            await asset_repository.create(CreateNamelessAsset())
