"""Doubles shared by the Mongo repository unit tests."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, DateTime, LoomStruct, ServerDefault
from loom.stores.mongo.ids import IdPolicy
from loom.stores.mongo.repository import MongoRepository

from ._fake import FakeMongoClient


class Counter(BaseModel):
    __tablename__ = "counters"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    value: int = ColumnField()


class AcmeArticleView(LoomStruct):
    slug: str


class AcmeArticleViewRepository(MongoRepository[AcmeArticleView, Any]):
    pass


class ArticleCreate(BaseModel):
    slug: str
    title: str
    views: int = 0


class AcmeMongoNote(BaseModel):
    """Model whose key is minted by loom: ``ServerDefault.UUID4`` plus a NOW column."""

    __tablename__ = "notes"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)
    body: str = ColumnField(length=64)
    created_at: datetime | None = ColumnField(server_default=ServerDefault.NOW, nullable=True)


class AcmeObjectNote(AcmeMongoNote):
    __tablename__ = "object_notes"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.OBJECT_ID)


class NoteCreate(BaseModel):
    body: str
    id: str | None = None


class Article(BaseModel):
    """Model with a non-``_id`` primary key so the ``slug`` -> ``_id`` mapping is exercised."""

    __tablename__ = "articles"

    slug: str = ColumnField(primary_key=True, length=32)
    title: str = ColumnField(length=64)
    views: int = ColumnField()
    published_at: datetime | None = ColumnField(DateTime(tz=False), nullable=True, default=None)


class RegistryContainer(Protocol):
    def __call__(
        self,
        client: FakeMongoClient,
        *,
        collections: dict[str, str] | None = None,
        id_policy: IdPolicy | None = None,
        logical_models: tuple[type[LoomStruct], ...] = (),
        models: tuple[type[BaseModel], ...] = ...,
    ) -> LoomContainer: ...
