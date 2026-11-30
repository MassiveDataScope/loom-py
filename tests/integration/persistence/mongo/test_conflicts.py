"""A real server's duplicate in a secondary unique index is a Conflict naming the field."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from uuid import uuid4

import pytest
from pymongo import AsyncMongoClient

from loom.core.errors import Conflict
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions
from tests.helpers.driver_errors import ROW_VALUE

from .conftest import _SessionDatabase

pytestmark = [pytest.mark.integration, pytest.mark.mongo]


class TitledArticle(BaseModel):
    __tablename__ = "titled_articles"

    slug: str = ColumnField(primary_key=True, length=32)
    title: str = ColumnField(length=64)


class TitledArticleCreate(BaseModel):
    slug: str
    title: str


class TitledArticleUpdate(BaseModel):
    title: str | None = None


@pytest.fixture
async def articles(
    mongo_client: AsyncMongoClient[Any], mongo_database: _SessionDatabase
) -> MongoRepository[TitledArticle, str]:
    """A repository over a fresh collection with a unique index on ``title``, one row taken."""
    collection = mongo_client[mongo_database.name][f"titled_articles_{uuid4().hex}"]
    await collection.create_index("title", unique=True)
    repository: MongoRepository[TitledArticle, str] = MongoRepository(
        TitledArticle,
        collection,
        session_provider=MongoSessions(mongo_client, store=DEFAULT_STORE),
        cursor_codec=CursorCodec(signing="ephemeral"),
    )
    await repository.create(TitledArticleCreate(slug="taken", title=ROW_VALUE))
    await repository.create(TitledArticleCreate(slug="free", title="free"))
    return repository


class TestSecondaryUniqueIndex:
    @pytest.mark.parametrize(
        "write",
        [
            lambda repo: repo.create(TitledArticleCreate(slug="new", title=ROW_VALUE)),
            lambda repo: repo.create_many([TitledArticleCreate(slug="new", title=ROW_VALUE)]),
            lambda repo: repo.update("free", TitledArticleUpdate(title=ROW_VALUE)),
        ],
        ids=["create", "create-many", "update"],
    )
    async def test_a_taken_title_raises_a_conflict_naming_the_field(
        self,
        articles: MongoRepository[TitledArticle, str],
        write: Callable[[MongoRepository[TitledArticle, str]], Awaitable[object]],
    ) -> None:
        with pytest.raises(Conflict) as raised:
            await write(articles)

        assert raised.value.message == "TitledArticle with the same title already exists."
