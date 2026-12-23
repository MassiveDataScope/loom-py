"""Cached list reads over a SQLAlchemy model whose primary key is composite.

The cached index stores each row's full key; msgpack hands it back as a list,
so the wrapper must restore the tuple the entity entries and ``get_by_id`` use.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import pytest

from loom.core.cache.keys import entity_key
from loom.core.stores.repository import (
    CursorResult,
    PageParams,
    PageResult,
    PaginationMode,
    QuerySpec,
)
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.unit.core.conftest import SessionManagerFactory

from ._doubles import (
    _KEYS,
    AcmeCachedEntry,
    AcmeCompositeCacheEnv,
    _Cached,
    _Key,
)

_PROFILE = "default"


_Read = Callable[[_Cached], Awaitable[PageResult[AcmeCachedEntry] | CursorResult[AcmeCachedEntry]]]


def _read_paginated(wrapper: _Cached) -> Awaitable[PageResult[AcmeCachedEntry]]:
    return wrapper.list_paginated(make(PageParams, page=1, limit=10))


def _read_cursor(
    wrapper: _Cached,
) -> Awaitable[PageResult[AcmeCachedEntry] | CursorResult[AcmeCachedEntry]]:
    return wrapper.list_with_query(make(QuerySpec, pagination=PaginationMode.CURSOR, limit=10))


_READS = pytest.mark.parametrize(
    "read", [_read_paginated, _read_cursor], ids=["list_paginated", "list_with_query_cursor"]
)


@pytest.fixture
async def session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(AcmeCachedEntry)


def _keys(result: PageResult[AcmeCachedEntry] | CursorResult[AcmeCachedEntry]) -> list[_Key]:
    return [(item.account_id, item.id) for item in result.items]


async def _evict(env: AcmeCompositeCacheEnv, key: _Key) -> None:
    tags = env.resolver.entity_tags(env.wrapper.entity_name, key)
    fingerprint = await env.resolver.fingerprint(tags)
    del env.backend.data[entity_key(env.wrapper.entity_name, key, _PROFILE, fingerprint, scope="")]


class TestCachedList:
    @_READS
    async def test_warm_read_serves_every_row_from_the_cache(
        self, env: AcmeCompositeCacheEnv, read: _Read
    ) -> None:
        await read(env.wrapper)
        env.statements.clear()

        result = await read(env.wrapper)

        assert _keys(result) == _KEYS
        assert env.statements == []

    @_READS
    async def test_evicted_entity_is_reloaded_by_its_full_key(
        self, env: AcmeCompositeCacheEnv, read: _Read
    ) -> None:
        await read(env.wrapper)
        await _evict(env, (7, 2))

        result = await read(env.wrapper)

        assert _keys(result) == _KEYS

    async def test_several_evicted_entities_are_reloaded_by_their_full_keys(
        self, env: AcmeCompositeCacheEnv
    ) -> None:
        await _read_paginated(env.wrapper)
        for key in _KEYS:
            await _evict(env, key)

        result = await _read_paginated(env.wrapper)

        assert _keys(result) == _KEYS
        assert [item.rank for item in result.items] == [ident for _account, ident in _KEYS]


class TestEntityScopedRead:
    async def test_takes_the_full_key(self, env: AcmeCompositeCacheEnv) -> None:
        assert await env.wrapper.rank_of((7, 2)) == 2

    async def test_refuses_a_partial_key(self, env: AcmeCompositeCacheEnv) -> None:
        with pytest.raises(TypeError, match=r"received a int .*expected tuple\[int, int\]"):
            await env.wrapper.rank_of(7)
