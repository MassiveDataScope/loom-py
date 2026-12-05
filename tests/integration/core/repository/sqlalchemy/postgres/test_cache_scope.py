"""The repository cache on Postgres row-level security: one scope's rows stay in it."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from typing import Any, cast

import pytest
from sqlalchemy import text

from loom.core.cache import (
    CacheConfig,
    CachedRepository,
    CacheGateway,
    CacheStore,
    GenerationalDependencyResolver,
)
from loom.core.stores.repository import (
    PageParams,
    PaginationMode,
    QuerySpec,
    Repository,
    SortSpec,
)
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make

from ._doubles import (
    _APP_TENANT_SETTING,
    _ELEVATED_SETTING,
    _TENANT_SETTING,
    Note,
    NoteRepository,
    _settings,
)

pytestmark = pytest.mark.integration


def _tenant(tenant: str) -> Mapping[str, str]:
    return {_TENANT_SETTING: tenant}


@pytest.fixture
async def cached(
    note_repository: NoteRepository,
) -> AsyncIterator[CachedRepository[Note, Any, Any, int]]:
    CacheGateway.configure(
        {
            "default": {"cache": "aiocache.SimpleMemoryCache"},
            "cache_scope_data": {
                "cache": "aiocache.SimpleMemoryCache",
                "serializer": {"class": "loom.core.cache.serializer.MsgspecSerializer"},
                "namespace": "cache_scope_data",
            },
            "cache_scope_counters": {
                "cache": "aiocache.SimpleMemoryCache",
                "namespace": "cache_scope_counters",
            },
        }
    )
    data = CacheGateway(alias="cache_scope_data")
    counters = CacheGateway(alias="cache_scope_counters")
    config = CacheConfig(
        enabled=True,
        aiocache_alias="cache_scope_data",
        counter_alias="cache_scope_counters",
        default_ttl=120,
        default_list_ttl=60,
    )
    try:
        yield CachedRepository(
            repository=cast(Repository[Note, Any, Any, int], note_repository),
            config=config,
            cache=cast(CacheStore, data),
            dependency_resolver=GenerationalDependencyResolver(cast(CacheStore, counters)),
        )
    finally:
        await data.clear()
        await counters.clear()
        await data.close()
        await counters.close()


async def _as(settings: Mapping[str, str], read: Any) -> Any:
    token = _settings.set(settings)
    try:
        return await read()
    finally:
        _settings.reset(token)


async def _as_tenant(tenant: str, read: Any) -> Any:
    return await _as(_tenant(tenant), read)


class TestCacheScope:
    async def test_the_reader_role_is_subject_to_row_level_security(
        self,
        note_repository: NoteRepository,
    ) -> None:
        async with note_repository.session_manager.session() as session:
            row = (
                await session.execute(
                    text("SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user")
                )
            ).one()
        assert tuple(row) == (False, False)

    async def test_a_row_cached_by_id_for_one_scope_is_not_served_to_another(
        self,
        note_repository: NoteRepository,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        a_page = await _as_tenant(
            "a", lambda: note_repository.list_paginated(make(PageParams, page=1, limit=10))
        )
        a_id = a_page.items[0].id
        assert await _as_tenant("b", lambda: note_repository.get_by_id(a_id)) is None

        seen_by_a = await _as_tenant("a", lambda: cached.get_by_id(a_id))
        seen_by_b = await _as_tenant("b", lambda: cached.get_by_id(a_id))

        assert seen_by_a is not None
        assert seen_by_a.tenant == "a"
        assert seen_by_b is None

    async def test_a_page_cached_for_one_scope_is_not_served_to_another(
        self,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        page = make(PageParams, page=1, limit=10)

        seen_by_a = await _as_tenant("a", lambda: cached.list_paginated(page))
        seen_by_b = await _as_tenant("b", lambda: cached.list_paginated(page))

        assert sorted(note.body for note in seen_by_a.items) == ["a1", "a2"]
        assert [note.body for note in seen_by_b.items] == ["b1"]
        assert seen_by_b.total_count == 1

    async def test_a_custom_list_read_cached_for_one_scope_is_not_served_to_another(
        self,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        seen_by_a = await _as_tenant("a", lambda: cached.bodies())
        seen_by_b = await _as_tenant("b", lambda: cached.bodies())

        assert seen_by_a == ["a1", "a2"]
        assert seen_by_b == ["b1"]

    async def test_a_custom_entity_read_cached_for_one_scope_is_not_served_to_another(
        self,
        note_repository: NoteRepository,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        a_page = await _as_tenant(
            "a", lambda: note_repository.list_paginated(make(PageParams, page=1, limit=10))
        )
        a_id = a_page.items[0].id

        seen_by_a = await _as_tenant("a", lambda: cached.body_of(a_id))
        seen_by_b = await _as_tenant("b", lambda: cached.body_of(a_id))

        assert seen_by_a == "a1"
        assert seen_by_b == ""

    async def test_a_query_page_cached_for_one_scope_is_not_served_to_another(
        self,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        query = make(
            QuerySpec, sort=(SortSpec(field="id"),), pagination=PaginationMode.OFFSET, limit=10
        )

        seen_by_a = await _as_tenant("a", lambda: cached.list_with_query(query))
        seen_by_b = await _as_tenant("b", lambda: cached.list_with_query(query))

        assert [note.body for note in seen_by_a.items] == ["a1", "a2"]
        assert [note.body for note in seen_by_b.items] == ["b1"]

    async def test_a_page_cached_for_one_product_setting_is_not_served_to_another(
        self,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        """A policy may read a setting outside loom.scope.*; the cache keeps it apart too."""
        page = make(PageParams, page=1, limit=10)

        seen_by_a = await _as({_APP_TENANT_SETTING: "a"}, lambda: cached.list_paginated(page))
        seen_by_b = await _as({_APP_TENANT_SETTING: "b"}, lambda: cached.list_paginated(page))

        assert sorted(note.body for note in seen_by_a.items) == ["a1", "a2"]
        assert [note.body for note in seen_by_b.items] == ["b1"]

    async def test_a_page_cached_for_an_elevated_caller_is_not_served_to_a_plain_one(
        self,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        page = make(PageParams, page=1, limit=10)
        elevated = {_TENANT_SETTING: "a", _ELEVATED_SETTING: "on"}
        plain = {_TENANT_SETTING: "a", _ELEVATED_SETTING: ""}

        seen_elevated = await _as(elevated, lambda: cached.list_paginated(page))
        seen_plain = await _as(plain, lambda: cached.list_paginated(page))

        assert sorted(note.body for note in seen_elevated.items) == ["a1", "a2", "b1"]
        assert sorted(note.body for note in seen_plain.items) == ["a1", "a2"]

    async def test_reads_inside_a_caller_transaction_store_nothing(
        self,
        note_repository: NoteRepository,
        cached: CachedRepository[Note, Any, Any, int],
    ) -> None:
        """The provider changes inside an open transaction: the cache stays out of it.

        Postgres keeps the settings the transaction applied (tenant a), while a
        custom read that opens its own session runs under the live provider
        (tenant b), so no single scope describes both; neither is stored.
        """
        page = make(PageParams, page=1, limit=10)
        settings = _settings.set(_tenant("a"))
        try:
            async with SQLAlchemyUnitOfWork(note_repository.session_manager):
                session = note_repository.session_manager.active_session
                assert session is not None
                await session.execute(text("SELECT 1"))
                _settings.set(_tenant("b"))
                page_in_transaction = await cached.list_paginated(page)
                bodies_in_transaction = await cached.bodies()
        finally:
            _settings.reset(settings)

        bodies_for_a = await _as_tenant("a", lambda: cached.bodies())
        page_for_b = await _as_tenant("b", lambda: cached.list_paginated(page))

        assert sorted(note.body for note in page_in_transaction.items) == ["a1", "a2"]
        assert bodies_in_transaction == ["b1"]
        assert bodies_for_a == ["a1", "a2"]
        assert [note.body for note in page_for_b.items] == ["b1"]
