from __future__ import annotations

from typing import Any, cast

import pytest

from loom.core.di.container import LoomContainer
from loom.core.model import LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec
from loom.stores.mongo.ids import IdPolicy, Uuid4IdPolicy
from loom.stores.mongo.query_compiler import MongoQueryCompiler
from loom.stores.mongo.registry import MongoDatabase, build_mongo_repository_registration_module
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions

from ._fake import FakeMongoClient
from .doubles import AcmeMongoNote, Article, RegistryContainer


@pytest.fixture
def compiler() -> MongoQueryCompiler:
    return MongoQueryCompiler(Article, "slug")


@pytest.fixture
def registry_container() -> RegistryContainer:
    def build(
        client: FakeMongoClient,
        *,
        collections: dict[str, str] | None = None,
        id_policy: IdPolicy | None = None,
        logical_models: tuple[type[LoomStruct], ...] = (),
    ) -> LoomContainer:
        container = LoomContainer()
        module = build_mongo_repository_registration_module(
            cast(MongoDatabase, client["demo"]),
            (Article, AcmeMongoNote),
            collections=collections or {},
            id_policy=id_policy or Uuid4IdPolicy(),
            session_provider=MongoSessions(cast(Any, client), store=DEFAULT_STORE),
            cursor_codec=CursorCodec(signing="ephemeral"),
            store=DEFAULT_STORE,
            repository_type=MongoRepository,
            logical_models=logical_models,
        )
        module(container)
        return container

    return build
