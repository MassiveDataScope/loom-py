from __future__ import annotations

from collections.abc import Callable
from typing import Any, cast

import pytest
from bson import BSON
from bson.codec_options import CodecOptions

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec
from loom.stores.mongo.ids import IdPolicy, ObjectIdPolicy, Uuid4IdPolicy
from loom.stores.mongo.query_compiler import MongoQueryCompiler
from loom.stores.mongo.registry import MongoDatabase, MongoRepositoryBuilder
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions
from loom.testing import make

from ._fake import FakeCollection, FakeMongoClient
from .doubles import AcmeMongoNote, AcmeObjectNote, Article, ArticleCreate, RegistryContainer


class BsonCollection(FakeCollection):
    def _store(self, document: dict[str, Any]) -> Any:
        return super()._store(BSON.encode(document).decode(CodecOptions(tz_aware=True)))


@pytest.fixture
def bson_collection() -> FakeCollection:
    return BsonCollection()


@pytest.fixture
def object_id_policy() -> tuple[ObjectIdPolicy, list[object]]:
    keys: list[object] = []

    class ObservedPolicy(ObjectIdPolicy):
        @staticmethod
        def to_storage(value: object) -> object:
            keys.append(value)
            return ObjectIdPolicy.to_storage(value)

    return ObservedPolicy(), keys


@pytest.fixture
def collection() -> FakeCollection:
    return FakeCollection()


@pytest.fixture
def mongo_client() -> FakeMongoClient:
    return FakeMongoClient()


@pytest.fixture
def compiler() -> MongoQueryCompiler:
    return MongoQueryCompiler(Article, "slug")


@pytest.fixture
def article_create() -> ArticleCreate:
    return make(ArticleCreate, slug="a", title="A")


@pytest.fixture
def registry_container(ephemeral_cursor_codec: CursorCodec) -> RegistryContainer:
    def build(
        client: FakeMongoClient,
        *,
        collections: dict[str, str] | None = None,
        id_policy: IdPolicy | None = None,
        logical_models: tuple[type[LoomStruct], ...] = (),
        models: tuple[type[BaseModel], ...] = (Article, AcmeMongoNote, AcmeObjectNote),
    ) -> LoomContainer:
        container = LoomContainer()
        make(
            MongoRepositoryBuilder,
            database=cast(MongoDatabase, client["demo"]),
            collections=collections or {},
            id_policy=id_policy or Uuid4IdPolicy(),
            sessions=MongoSessions(cast(Any, client), store=DEFAULT_STORE),
            cursor_codec=ephemeral_cursor_codec,
        ).registration_module(
            models,
            repository_type=MongoRepository,
            logical_models=logical_models,
        )(container)
        return container

    return build


@pytest.fixture
def repository_for_client(
    ephemeral_cursor_codec: CursorCodec,
) -> Callable[[FakeMongoClient], MongoRepository[Article, str]]:
    def build(client: FakeMongoClient) -> MongoRepository[Article, str]:
        return MongoRepository(
            Article,
            client.collection("articles"),
            session_provider=MongoSessions(cast(Any, client), store=DEFAULT_STORE),
            cursor_codec=ephemeral_cursor_codec,
        )

    return build
