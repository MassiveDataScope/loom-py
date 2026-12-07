"""Mongo registration module: collection naming, id policy and capability bindings."""

from __future__ import annotations

import pytest
from bson import ObjectId

from loom.core.errors import InvalidType
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.repository import (
    Creatable,
    CursorCodec,
    CursorResult,
    Listable,
    PaginationMode,
    QuerySpec,
    Readable,
    RepositoryBuilder,
    SortSpec,
)
from loom.stores.mongo.ids import ObjectIdPolicy
from loom.stores.mongo.registry import MongoRepositoryBuilder
from loom.stores.mongo.repository import MongoRepository
from loom.testing import make
from tests.unit.core._doubles import RepositoryRegistrationFactory

from ._fake import FakeMongoClient
from .doubles import (
    AcmeArticleView,
    AcmeArticleViewRepository,
    AcmeObjectNote,
    Article,
    ArticleCreate,
    NoteCreate,
    RegistryContainer,
)


class TestMongoRegistry:
    def test_module_registers_the_store_builder(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container(FakeMongoClient())

        assert isinstance(container.resolve(RepositoryBuilder), MongoRepositoryBuilder)

    def test_module_registers_capability_bindings(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container(FakeMongoClient())

        assert isinstance(container.resolve(Readable[Article]), MongoRepository)
        assert container.resolve_repo(Article) is not None

    @pytest.mark.asyncio
    async def test_model_binds_to_the_collection_named_by_tablename(
        self, registry_container: RegistryContainer, article_create: ArticleCreate
    ) -> None:
        client = FakeMongoClient()
        container = registry_container(client)

        await container.resolve(Creatable[Article]).create(article_create)

        assert "a" in client.collection("articles").documents

    @pytest.mark.asyncio
    async def test_collections_override_replaces_the_table_name(
        self, registry_container: RegistryContainer, article_create: ArticleCreate
    ) -> None:
        client = FakeMongoClient()
        container = registry_container(client, collections={"Article": "posts"})

        await container.resolve(Creatable[Article]).create(article_create)

        assert "a" in client.collection("posts").documents
        assert "articles" not in client.collections

    @pytest.mark.asyncio
    async def test_id_policy_is_applied_to_generated_keys(
        self, registry_container: RegistryContainer
    ) -> None:
        client = FakeMongoClient()
        container = registry_container(client, id_policy=ObjectIdPolicy())

        created = await container.resolve(Creatable[AcmeObjectNote]).create(
            make(NoteCreate, body="hi")
        )

        assert ObjectId(created.id) in client.collection("object_notes").documents

    def test_store_builder_builds_the_registered_subclass(
        self,
        registered_repository: RepositoryRegistrationFactory,
        registry_container: RegistryContainer,
    ) -> None:
        class RegisteredRepository(MongoRepository[Article, str]):
            pass

        registered_repository(Article, RegisteredRepository)
        container = registry_container(FakeMongoClient())

        assert type(container.resolve_repo(Article)) is RegisteredRepository

    def test_registered_family_repository_over_a_non_persistible_model_is_refused(
        self,
        registered_repository: RepositoryRegistrationFactory,
        registry_container: RegistryContainer,
    ) -> None:
        registered_repository(AcmeArticleView, AcmeArticleViewRepository)

        with pytest.raises(
            InvalidType,
            match="^MongoRepository cannot serve non-persistible type AcmeArticleView$",
        ):
            registry_container(FakeMongoClient(), logical_models=(AcmeArticleView,))

    @pytest.mark.asyncio
    async def test_the_registered_codec_verifies_the_cursors_repositories_issue(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container(FakeMongoClient())
        for slug in ("a", "b", "c"):
            await container.resolve(Creatable[Article]).create(
                make(ArticleCreate, slug=slug, title=slug)
            )
        query = make(
            QuerySpec,
            sort=(make(SortSpec, field="slug"),),
            pagination=PaginationMode.CURSOR,
            limit=2,
        )
        page = await container.resolve(Listable[Article]).list_with_query(query)
        assert isinstance(page, CursorResult)
        assert page.next_cursor is not None

        position = container.resolve(CursorCodec).decode(
            page.next_cursor,
            backend="mongo",
            model=f"{Article.__module__}.Article",
            query=query,
            scope="",
            columns=make(ModelDeclaration, model=Article).scalar_column_annotations(),
            primary_key=("slug",),
        )

        assert position.keys == ("b",)
