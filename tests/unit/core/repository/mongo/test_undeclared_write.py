"""A Mongo write to a store the running execution did not declare never reaches the driver (T046).

Two Mongo stores run in one invocation. The audit repository's collection
records every call made on it: a refused write must leave it untouched,
whether or not the audit store rolls back.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, cast

import pytest
from pymongo import AsyncMongoClient

from loom.core.command import Command
from loom.core.errors import UndeclaredStoreWrite
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import CursorCodec
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.mongo.repository import MongoRepository, RepositoryCollection
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWorkFactory
from loom.testing import make

from ._fake import FakeCollection, FakeMongoClient
from .doubles import Article

pytestmark = pytest.mark.timeout(30)

AUDIT = StoreKey("audit")


class _RecordedCollection:
    """Delegates to a fake collection and records each method called on it."""

    def __init__(self, inner: FakeCollection) -> None:
        self._inner = inner
        self.calls: list[str] = []
        self.sessions: list[object] = []

    def __getattr__(self, name: str) -> Callable[..., Any]:
        method = getattr(self._inner, name)

        def recorded(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            self.sessions.append(kwargs.get("session"))
            return method(*args, **kwargs)

        return recorded


class _NewArticle(Command, frozen=True):
    slug: str
    title: str
    views: int


class _ArticleViews(Command, frozen=True):
    views: int


ArticleWrite = Callable[[MongoRepository[Article, str]], Awaitable[object]]

_WRITES: dict[str, ArticleWrite] = {
    "create": lambda repo: repo.create(_NewArticle(slug="b", title="B", views=0)),
    "create_many": lambda repo: repo.create_many([_NewArticle(slug="b", title="B", views=0)]),
    "update": lambda repo: repo.update("a", _ArticleViews(views=2)),
    "delete": lambda repo: repo.delete("a"),
}


def _client(fake: FakeMongoClient) -> AsyncMongoClient[Any]:
    return cast(AsyncMongoClient[Any], fake)


class AcmeUndeclaredWriteStores:
    """A transactional default store and an audit store, its articles seeded with ``a``."""

    def __init__(self, audit_rolls_back: bool) -> None:
        self.default = FakeMongoClient()
        self.audit = FakeMongoClient()
        self.audit_rolls_back = audit_rolls_back
        inner = self.audit.collection("articles")
        inner.documents["a"] = {"_id": "a", "title": "A", "views": 1, "published_at": None}
        self.collection = _RecordedCollection(inner)
        self.articles = MongoRepository(
            Article,
            cast(RepositoryCollection, self.collection),
            session_provider=MongoSessions(_client(self.audit), AUDIT),
            cursor_codec=CursorCodec(signing="ephemeral"),
        )

    def coordinator(self) -> OrderedCommits:
        audit = (
            MongoUnitOfWorkFactory.transactional(_client(self.audit), AUDIT)
            if self.audit_rolls_back
            else MongoUnitOfWorkFactory.without_transactions()
        )
        default = MongoUnitOfWorkFactory.transactional(_client(self.default), DEFAULT_STORE)
        return OrderedCommits({DEFAULT_STORE: default, AUDIT: audit})


@pytest.fixture(params=[True, False], ids=["transactional-audit", "audit-without-transactions"])
def stores(request: pytest.FixtureRequest) -> AcmeUndeclaredWriteStores:
    return AcmeUndeclaredWriteStores(audit_rolls_back=request.param)


class TestMongoUndeclaredWrite:
    @pytest.mark.parametrize("operation", sorted(_WRITES))
    async def test_an_undeclared_write_is_refused_before_the_driver(
        self, stores: AcmeUndeclaredWriteStores, operation: str
    ) -> None:
        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(Frame(DEFAULT_STORE)),
        ):
            with pytest.raises(UndeclaredStoreWrite, match="store 'audit'"):
                await _WRITES[operation](stores.articles)

        assert stores.collection.calls == []

    @pytest.mark.parametrize("operation", sorted(_WRITES))
    async def test_a_joined_write_reaches_the_driver(
        self, stores: AcmeUndeclaredWriteStores, operation: str
    ) -> None:
        joined = Frame(DEFAULT_STORE, frozenset({AUDIT}))

        async with InvocationScope.open(stores.coordinator()) as scope, scope.frame(joined):
            await _WRITES[operation](stores.articles)

        assert stores.collection.calls != []

    @pytest.mark.parametrize(
        "read",
        [
            pytest.param(lambda repo: repo.get_by_id("a"), id="get"),
            pytest.param(lambda repo: repo.update("a", {}), id="empty-patch"),
        ],
    )
    async def test_a_read_of_an_undeclared_store_is_not_refused(
        self, stores: AcmeUndeclaredWriteStores, read: ArticleWrite
    ) -> None:
        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(Frame(DEFAULT_STORE)),
        ):
            found = await read(stores.articles)

        assert found is not None
        assert found.title == "A"

    async def test_empty_patch_reads_the_callers_uncommitted_update(
        self,
        stores: AcmeUndeclaredWriteStores,
    ) -> None:
        coordinator = stores.coordinator()
        async with InvocationScope.open(coordinator) as scope:
            async with scope.frame(make(Frame, primary=DEFAULT_STORE, joined=frozenset({AUDIT}))):
                await stores.articles.update("a", {"views": 9})
                scope.mutations = []

                row = await stores.articles.update("a", {})

                assert row is not None
                assert (row.views, stores.collection.calls, scope.mutations) == (
                    9,
                    ["find_one_and_update", "find_one"],
                    [],
                )
                handle = scope.participants[AUDIT].handle
                assert stores.collection.sessions == [handle, handle]
                assert len(stores.audit.sessions) == int(stores.audit_rolls_back)
                assert all(
                    session is handle and not session.ended for session in stores.audit.sessions
                )
            await coordinator.finish(scope, None)
        assert all(session.ended for session in stores.audit.sessions)
