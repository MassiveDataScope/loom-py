"""A write to one row evicts that row, every list and every dependent; nothing else.

The generational resolver bumps ``entity:list`` and ``entity:id:<k>`` per id
on every event; it never bumps the bare entity tag.
Whether a key survived is judged by the repository call count, the only
observable the cache-aside path offers.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from operator import methodcaller
from typing import Any

import pytest

from loom.core.cache import CacheConfig, CachedRepository
from loom.core.stores.repository import PageParams
from loom.core.stores.repository.query import QuerySpec
from loom.testing import make

from ._doubles import (
    ROW_A,
    ROW_B,
    AcmeCacheWidget,
    CachedEnv,
    ParentRepository,
    WidgetCreate,
    WidgetUpdate,
    WritableRepository,
)

LIST_TAG_KEY = "tag:widget:list"
NEW_WIDGET = make(WidgetCreate, name="c")
UPDATED_WIDGET = make(WidgetUpdate, name="a-updated")

Write = Callable[
    [CachedRepository[AcmeCacheWidget, WidgetCreate, WidgetUpdate, Any]], Awaitable[object]
]

every_write = pytest.mark.parametrize(
    "write",
    [
        pytest.param(methodcaller("create", NEW_WIDGET), id="create"),
        pytest.param(methodcaller("update", ROW_A, UPDATED_WIDGET), id="update"),
        pytest.param(methodcaller("delete", ROW_A), id="delete"),
    ],
)


class TestPerIdInvalidation:
    """AC5: a write to row A leaves the cached read of row B untouched."""

    @staticmethod
    async def _warm_both_rows(write_env: CachedEnv[AcmeCacheWidget]) -> None:
        await write_env.wrapper.get_by_id(ROW_A)
        await write_env.wrapper.get_by_id(ROW_B)
        assert write_env.repository.get_by_id_calls == 2

    @pytest.mark.asyncio
    async def test_update_evicts_only_the_updated_row(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        await self._warm_both_rows(write_env)

        await write_env.wrapper.update(ROW_A, UPDATED_WIDGET)

        other = await write_env.wrapper.get_by_id(ROW_B)
        assert other is not None
        assert write_env.repository.get_by_id_calls == 2
        updated = await write_env.wrapper.get_by_id(ROW_A)
        assert updated is not None
        assert updated.name == "a-updated"
        assert write_env.repository.get_by_id_calls == 3

    @pytest.mark.asyncio
    async def test_delete_evicts_only_the_deleted_row(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        await self._warm_both_rows(write_env)

        assert await write_env.wrapper.delete(ROW_A) is True

        other = await write_env.wrapper.get_by_id(ROW_B)
        assert other is not None
        assert write_env.repository.get_by_id_calls == 2
        assert await write_env.wrapper.get_by_id(ROW_A) is None
        assert write_env.repository.get_by_id_calls == 3

    @pytest.mark.asyncio
    async def test_entity_scoped_read_of_another_row_stays_warm(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        assert await write_env.wrapper.note_count(ROW_A) == 1
        assert await write_env.wrapper.note_count(ROW_B) == 1
        assert write_env.repository.note_count_calls == 2

        await write_env.wrapper.update(ROW_B, make(WidgetUpdate, name="bbb"))

        assert await write_env.wrapper.note_count(ROW_A) == 1
        assert write_env.repository.note_count_calls == 2
        assert await write_env.wrapper.note_count(ROW_B) == 3
        assert write_env.repository.note_count_calls == 3


class TestListsAndDependentsDie:
    """AC6: every list index, list-scoped read and dependent read misses after a write."""

    @every_write
    @pytest.mark.asyncio
    async def test_every_list_read_misses_after_a_write(
        self, write_env: CachedEnv[AcmeCacheWidget], write: Write
    ) -> None:
        page = make(PageParams, page=1, limit=10)
        query = make(QuerySpec, page=1, limit=10)
        for _ in range(2):
            await write_env.wrapper.list_paginated(page)
            await write_env.wrapper.list_with_query(query)
            await write_env.wrapper.all_names()
        repository = write_env.repository
        assert isinstance(repository, WritableRepository)
        assert repository.list_paginated_calls == 1
        assert repository.list_with_query_calls == 1
        assert repository.all_names_calls == 1

        await write(write_env.wrapper)

        await write_env.wrapper.list_paginated(page)
        await write_env.wrapper.list_with_query(query)
        await write_env.wrapper.all_names()
        assert repository.list_paginated_calls == 2
        assert repository.list_with_query_calls == 2
        assert repository.all_names_calls == 2

    @every_write
    @pytest.mark.asyncio
    async def test_dependent_parent_read_misses_after_a_write(
        self, write_env: CachedEnv[AcmeCacheWidget], cache_config: CacheConfig, write: Write
    ) -> None:
        parent = ParentRepository([make(AcmeCacheWidget, id=7, name="p")], AcmeCacheWidget)
        parent_wrapper = write_env.rewrap(parent, cache_config)
        await parent_wrapper.get_by_id(7)
        await parent_wrapper.get_by_id(7)
        assert parent.get_by_id_calls == 1

        await write(write_env.wrapper)

        await parent_wrapper.get_by_id(7)
        assert parent.get_by_id_calls == 2


class TestBumpAccounting:
    """AC7/AC8 on the direct path: which counters a write increments."""

    @pytest.mark.asyncio
    async def test_create_bumps_the_list_and_id_tags_only(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        created = await write_env.wrapper.create(NEW_WIDGET)

        assert set(write_env.backend.incr_keys) == {LIST_TAG_KEY, f"tag:widget:id:{created.id}"}
        assert len(write_env.backend.incr_keys) == 2

    @pytest.mark.asyncio
    async def test_create_many_bumps_the_list_once_and_every_id(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        created = await write_env.wrapper.create_many(
            [NEW_WIDGET, make(WidgetCreate, name="d"), make(WidgetCreate, name="e")]
        )

        assert len(created) == 3
        assert set(write_env.backend.incr_keys) == {LIST_TAG_KEY} | {
            f"tag:widget:id:{row.id}" for row in created
        }
        assert len(write_env.backend.incr_keys) == 4

    @pytest.mark.asyncio
    async def test_update_bumps_the_list_and_id_tags_only(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        await write_env.wrapper.update(ROW_A, UPDATED_WIDGET)

        assert sorted(write_env.backend.incr_keys) == [f"tag:widget:id:{ROW_A}", LIST_TAG_KEY]

    @pytest.mark.asyncio
    async def test_delete_bumps_the_list_and_id_tags_only(
        self, write_env: CachedEnv[AcmeCacheWidget]
    ) -> None:
        await write_env.wrapper.delete(ROW_A)

        assert sorted(write_env.backend.incr_keys) == [f"tag:widget:id:{ROW_A}", LIST_TAG_KEY]
