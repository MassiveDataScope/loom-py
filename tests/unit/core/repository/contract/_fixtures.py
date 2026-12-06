"""Repository fixtures shared by the fake backend contract and live Mongo tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from typing import Any

import msgspec
import pytest
from sqlalchemy import select

from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.mongo.repository import MongoRepository
from loom.stores.sqlalchemy.schema import get_compiled
from loom.testing.in_memory import InMemoryRepository

from ._doubles import SEED, BackendCase


@pytest.fixture
def open_repository(
    case: BackendCase, request: pytest.FixtureRequest
) -> Callable[..., AbstractAsyncContextManager[Any]]:
    """Open a repository of a given model over a fresh empty store, as ``repository`` does."""
    for name in case.fixtures:
        request.getfixturevalue(name)
    return case.repository_factory


@pytest.fixture
async def repository(
    open_repository: Callable[..., AbstractAsyncContextManager[Any]],
) -> AsyncIterator[Any]:
    async with open_repository() as repo:
        yield repo


@pytest.fixture
async def seeded(case: BackendCase, repository: Any) -> Any:
    """The repository with :data:`SEED` persisted, one ``create`` per row."""
    for row in SEED:
        await repository.create(row)
    return repository


@pytest.fixture
def stored_row() -> Callable[[Any, Any], Awaitable[Mapping[str, Any] | None]]:
    """Read each repository's physical data without its output conversion."""

    async def read(repository: Any, obj_id: Any) -> Mapping[str, Any] | None:
        if isinstance(repository, InMemoryRepository):
            raw = repository._store.get(repository._key.values_of(obj_id))
            return None if raw is None else msgspec.structs.asdict(raw)
        if isinstance(repository, MongoRepository):
            return await repository._collection.find_one({"_id": obj_id})
        if isinstance(repository, DynamoDBRepository):
            response = repository._client.get_item(
                TableName=repository._table_name, Key=repository._encode_key(obj_id)
            )
            item = response.get("Item")
            return None if item is None else repository._decode_item(item)
        compiled = get_compiled(repository.model, metadata=repository.session_manager.metadata)
        table = compiled.__table__
        keys = zip(table.primary_key.columns, repository._id_values(obj_id), strict=True)
        async with repository.session_manager.engine.connect() as connection:
            rows = await connection.execute(
                select(table).where(*(col == value for col, value in keys))
            )
            row = rows.mappings().one_or_none()
        return row

    return read
