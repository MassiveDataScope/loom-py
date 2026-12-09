"""Every cache key carries the caller's scope, and a write still reaches every scope."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from loom.core.cache import CachedRepository
from loom.core.cache.decorators import cache_query
from loom.core.cache.keys import (
    custom_query_key,
    entity_key,
    full_hash,
    list_index_key,
    query_index_key,
)
from loom.core.errors import InvalidType
from loom.core.stores.repository import PageParams
from loom.core.stores.repository.query import QuerySpec
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make

from ._doubles import (
    ROW_A,
    SCOPE_A,
    SCOPE_B,
    AcmeCacheWidget,
    CachedEnv,
    CountingCacheStore,
    CountingRepository,
    ScopedRepository,
    SessionScopedWidgetRepository,
    WidgetUpdate,
)

PAGE = make(PageParams, page=1, limit=10)


class TransactionRepository(ScopedRepository):
    """Double that reports a caller-scoped session while ``in_transaction`` is set."""

    def __init__(self, rows: Sequence[AcmeCacheWidget]) -> None:
        super().__init__(rows)
        self.in_transaction = False
        self.names_in_calls = 0

    def has_caller_scoped_session(self) -> bool:
        return self.in_transaction

    @cache_query(scope="list")
    async def names_in(self, prefix: str = "", session: Any = None) -> list[str]:
        """Custom read that accepts a session passed by hand."""
        _ = session
        self.names_in_calls += 1
        return [row.name for row in self.storage.values() if row.name.startswith(prefix)]


class SwitchingRepository(ScopedRepository):
    """Double whose caller scope changes while a read is loading."""

    async def get_by_id(self, obj_id: Any, profile: str = "default") -> AcmeCacheWidget | None:
        self.scope = SCOPE_B
        return await super().get_by_id(obj_id, profile)

    async def list_paginated(self, *args: Any, **kwargs: Any) -> Any:
        self.scope = SCOPE_B
        return await super().list_paginated(*args, **kwargs)

    @cache_query(scope="list")
    async def all_names(self) -> list[str]:
        self.scope = SCOPE_B
        return [row.name for row in self.storage.values()]


class _SessionManager:
    def __init__(self, has_session_settings: bool) -> None:
        self.has_session_settings = has_session_settings


class SettingsRepository(CountingRepository[AcmeCacheWidget]):
    """Double whose sessions may carry settings, but which reports no scope."""

    def __init__(self, has_session_settings: bool) -> None:
        super().__init__([make(AcmeCacheWidget, id=ROW_A, name="a")], AcmeCacheWidget)
        self.session_manager = _SessionManager(has_session_settings)


class TestKeys:
    def test_an_entity_key_differs_by_scope(self) -> None:
        keys = {entity_key("widget", 1, "default", "f", scope=s) for s in ("", SCOPE_A, SCOPE_B)}

        assert len(keys) == 3

    def test_a_list_index_key_differs_by_scope(self) -> None:
        keys = {
            list_index_key("widget", "f", 1, 10, "default", "d", scope=s)
            for s in ("", SCOPE_A, SCOPE_B)
        }

        assert len(keys) == 3

    def test_a_query_index_key_differs_by_scope(self) -> None:
        keys = {
            query_index_key("widget", "q", "default", "d", scope=s) for s in ("", SCOPE_A, SCOPE_B)
        }

        assert len(keys) == 3

    def test_a_custom_query_key_differs_by_scope(self) -> None:
        keys = {
            custom_query_key("widget", "all_names", "h", "d", scope=s)
            for s in ("", SCOPE_A, SCOPE_B)
        }

        assert len(keys) == 3

    def test_an_unscoped_key_carries_an_empty_scope(self) -> None:
        assert entity_key("widget", 1, "default", "f", scope="").endswith(":scope=")
        assert list_index_key("widget", "f", 1, 10, "default", "d", scope="").endswith(":scope=")

    def test_a_key_carries_the_scope_digest_not_its_values(self) -> None:
        key = entity_key("widget", 1, "default", "f", scope=SCOPE_A)

        assert "tenant" not in key
        assert key.endswith(f":scope={full_hash(SCOPE_A)}")

    def test_the_full_hash_is_the_whole_sha256(self) -> None:
        assert len(full_hash("x")) == 64


class TestReadsStayInTheirScope:
    @pytest.mark.asyncio
    async def test_a_row_cached_for_one_scope_is_read_again_for_another(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        await scoped_cache.wrapper.get_by_id(ROW_A)
        await scoped_cache.wrapper.get_by_id(ROW_A)
        scoped_repository.scope = SCOPE_B
        await scoped_cache.wrapper.get_by_id(ROW_A)

        assert scoped_cache.repository.get_by_id_calls == 2

    @pytest.mark.asyncio
    async def test_a_page_cached_for_one_scope_is_read_again_for_another(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        await scoped_cache.wrapper.list_paginated(PAGE)
        await scoped_cache.wrapper.list_paginated(PAGE)
        scoped_repository.scope = SCOPE_B
        await scoped_cache.wrapper.list_paginated(PAGE)

        assert scoped_cache.repository.list_paginated_calls == 2

    @pytest.mark.asyncio
    async def test_a_custom_list_read_cached_for_one_scope_runs_again_for_another(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        await scoped_cache.wrapper.all_names()
        await scoped_cache.wrapper.all_names()
        scoped_repository.scope = SCOPE_B
        await scoped_cache.wrapper.all_names()

        assert scoped_repository.all_names_calls == 2

    @pytest.mark.asyncio
    async def test_a_custom_entity_read_cached_for_one_scope_runs_again_for_another(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        await scoped_cache.wrapper.note_count(ROW_A)
        await scoped_cache.wrapper.note_count(ROW_A)
        scoped_repository.scope = SCOPE_B
        await scoped_cache.wrapper.note_count(ROW_A)

        assert scoped_cache.repository.note_count_calls == 2


class TestAWriteReachesEveryScope:
    @pytest.mark.asyncio
    async def test_an_update_evicts_the_row_in_every_scope(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        repository = scoped_repository
        for scope in (SCOPE_A, SCOPE_B, SCOPE_A, SCOPE_B):
            repository.scope = scope
            await scoped_cache.wrapper.get_by_id(ROW_A)
        assert repository.get_by_id_calls == 2

        repository.scope = SCOPE_A
        await scoped_cache.wrapper.update(ROW_A, make(WidgetUpdate, name="a-updated"))

        for scope in (SCOPE_A, SCOPE_B):
            repository.scope = scope
            row = await scoped_cache.wrapper.get_by_id(ROW_A)
            assert row is not None
            assert row.name == "a-updated"
        assert repository.get_by_id_calls == 4

    @pytest.mark.asyncio
    async def test_an_update_evicts_the_page_in_every_scope(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        repository = scoped_repository
        for scope in (SCOPE_A, SCOPE_B, SCOPE_A, SCOPE_B):
            repository.scope = scope
            await scoped_cache.wrapper.list_paginated(PAGE)
        assert repository.list_paginated_calls == 2

        repository.scope = SCOPE_B
        await scoped_cache.wrapper.update(ROW_A, make(WidgetUpdate, name="a-updated"))

        for scope in (SCOPE_A, SCOPE_B):
            repository.scope = scope
            await scoped_cache.wrapper.list_paginated(PAGE)
        assert repository.list_paginated_calls == 4

    @pytest.mark.asyncio
    async def test_an_update_evicts_the_custom_reads_in_every_scope(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        repository = scoped_repository
        for scope in (SCOPE_A, SCOPE_B, SCOPE_A, SCOPE_B):
            repository.scope = scope
            await scoped_cache.wrapper.all_names()
            await scoped_cache.wrapper.note_count(ROW_A)
        assert (repository.all_names_calls, repository.note_count_calls) == (2, 2)

        repository.scope = SCOPE_A
        await scoped_cache.wrapper.update(ROW_A, make(WidgetUpdate, name="a-updated"))

        for scope in (SCOPE_A, SCOPE_B):
            repository.scope = scope
            assert await scoped_cache.wrapper.all_names() == ["a-updated", "b"]
            assert await scoped_cache.wrapper.note_count(ROW_A) == len("a-updated")
        assert (repository.all_names_calls, repository.note_count_calls) == (4, 4)


class TestTheScopeIsNeverLost:
    def test_the_wrapper_forwards_the_wrapped_scope(
        self, scoped_cache: CachedEnv[AcmeCacheWidget], scoped_repository: ScopedRepository
    ) -> None:
        scoped_repository.scope = SCOPE_B

        assert scoped_cache.wrapper.cache_scope() == SCOPE_B

    def test_an_unscoped_repository_reports_the_empty_scope(self) -> None:
        wrapper = CountingCacheStore().wrap(
            CountingRepository([make(AcmeCacheWidget, id=ROW_A, name="a")], AcmeCacheWidget),
        )

        assert wrapper.cache_scope() == ""

    @pytest.mark.asyncio
    async def test_a_wrapper_around_a_wrapper_keys_by_the_innermost_scope(self) -> None:
        repository = ScopedRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        outer = CountingCacheStore().wrap(CountingCacheStore().wrap(repository))

        await outer.get_by_id(ROW_A)
        repository.scope = SCOPE_B
        await outer.get_by_id(ROW_A)

        assert repository.get_by_id_calls == 2

    def test_a_repository_with_session_settings_and_no_scope_is_refused(self) -> None:
        repository = SettingsRepository(has_session_settings=True)
        backend = CountingCacheStore()

        with pytest.raises(InvalidType, match="cache_scope"):
            backend.wrap(repository)

    def test_a_repository_without_session_settings_needs_no_scope(self) -> None:
        wrapper = CountingCacheStore().wrap(SettingsRepository(has_session_settings=False))

        assert wrapper.cache_scope() == ""


class TestAScopeChangeSkipsTheWrite:
    """The scope is read once per operation; a write is skipped if it changed since."""

    @pytest.mark.asyncio
    async def test_an_entity_loaded_under_one_scope_is_not_stored_after_a_change(self) -> None:
        repository = SwitchingRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        backend = CountingCacheStore()
        wrapper = backend.wrap(repository)

        row = await wrapper.get_by_id(ROW_A)

        assert row is not None
        assert not backend.entity_entries()

    @pytest.mark.asyncio
    async def test_a_page_loaded_under_one_scope_is_not_stored_after_a_change(self) -> None:
        repository = SwitchingRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        backend = CountingCacheStore()
        wrapper = backend.wrap(repository)

        page = await wrapper.list_paginated(PAGE)

        assert [row.id for row in page.items] == [ROW_A]
        assert not [key for key in backend.data if not key.startswith("tag:")]

    @pytest.mark.asyncio
    async def test_a_custom_read_under_one_scope_is_not_stored_after_a_change(self) -> None:
        repository = SwitchingRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        backend = CountingCacheStore()
        wrapper = backend.wrap(repository)

        assert await wrapper.all_names() == ["a"]
        assert not [key for key in backend.data if ":custom:" in key]

    @pytest.mark.asyncio
    async def test_a_page_reads_the_scope_for_its_keys_and_once_more_before_its_writes(
        self,
    ) -> None:
        repository = ScopedRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        repository.reads = 0
        wrapper = CountingCacheStore().wrap(repository)

        await wrapper.list_paginated(PAGE)

        # One read for the keys and one check before the writes.
        assert repository.reads == 2


class TestACallerTransactionBypassesTheCache:
    """Inside a caller-owned transaction every cached read goes to the repository."""

    @pytest.mark.asyncio
    async def test_every_read_reaches_the_repository_and_nothing_is_stored(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        repository.in_transaction = True
        backend = CountingCacheStore()
        wrapper = backend.wrap(repository)

        for _ in range(2):
            await wrapper.get_by_id(ROW_A)
            await wrapper.list_paginated(PAGE)
            await wrapper.list_with_query(make(QuerySpec, page=1, limit=10))
            await wrapper.all_names()

        calls = (
            repository.get_by_id_calls,
            repository.list_paginated_calls,
            repository.list_with_query_calls,
            repository.all_names_calls,
        )
        assert calls == (2, 2, 2, 2)
        assert not [key for key in backend.data if not key.startswith("tag:")]

    @pytest.mark.asyncio
    async def test_reads_after_the_transaction_use_the_cache_again(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        wrapper = CountingCacheStore().wrap(repository)

        repository.in_transaction = True
        await wrapper.get_by_id(ROW_A)
        repository.in_transaction = False
        await wrapper.get_by_id(ROW_A)
        await wrapper.get_by_id(ROW_A)

        assert repository.get_by_id_calls == 2


class TestASessionPassedByHandBypassesTheCache:
    @pytest.mark.asyncio
    async def test_a_custom_read_given_a_session_is_never_cached(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        backend = CountingCacheStore()
        wrapper = backend.wrap(repository)

        await wrapper.names_in(session=object())
        await wrapper.names_in(session=object())

        assert repository.names_in_calls == 2
        assert not [key for key in backend.data if ":custom:" in key]

    @pytest.mark.asyncio
    async def test_the_same_read_without_a_session_is_cached(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        wrapper = CountingCacheStore().wrap(repository)

        await wrapper.names_in()
        await wrapper.names_in()

        assert repository.names_in_calls == 1

    @pytest.mark.asyncio
    async def test_a_session_passed_positionally_is_never_cached(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        backend = CountingCacheStore()
        wrapper = backend.wrap(repository)

        await wrapper.names_in("a", object())
        await wrapper.names_in("a", object())

        assert repository.names_in_calls == 2
        assert not [key for key in backend.data if ":custom:" in key]

    @pytest.mark.asyncio
    async def test_a_session_of_none_is_cached_like_no_session(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        wrapper = CountingCacheStore().wrap(repository)

        await wrapper.names_in("a", None)
        await wrapper.names_in("a", None)

        assert repository.names_in_calls == 1


class TestAWrapperAroundAWrapperInATransaction:
    def test_the_wrapper_reports_the_wrapped_caller_scoped_session(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        wrapper = CountingCacheStore().wrap(repository)

        repository.in_transaction = True
        assert wrapper.has_caller_scoped_session() is True
        repository.in_transaction = False
        assert wrapper.has_caller_scoped_session() is False

    def test_a_wrapper_over_a_repository_without_the_capability_reports_none(self) -> None:
        wrapper = CountingCacheStore().wrap(
            CountingRepository([make(AcmeCacheWidget, id=ROW_A, name="a")], AcmeCacheWidget),
        )

        assert wrapper.has_caller_scoped_session() is False

    @pytest.mark.asyncio
    async def test_the_outer_cache_stays_out_of_the_transaction_too(self) -> None:
        repository = TransactionRepository([make(AcmeCacheWidget, id=ROW_A, name="a")])
        repository.in_transaction = True
        outer_backend = CountingCacheStore()
        outer = outer_backend.wrap(CountingCacheStore().wrap(repository))

        await outer.get_by_id(ROW_A)
        await outer.get_by_id(ROW_A)

        assert repository.get_by_id_calls == 2
        assert not [key for key in outer_backend.data if not key.startswith("tag:")]


class TestASessionScopedReadFollowsTheSameRule:
    @pytest.mark.asyncio
    async def test_a_read_without_a_session_is_cached(
        self,
        cached_sql_widgets: tuple[
            ROW_A,
            SCOPE_A,
            SCOPE_B,
            ScopedRepository,
            SessionScopedWidgetRepository,
            CachedRepository[AcmeCacheWidget, Any, Any, int],
        ],
    ) -> None:
        repository, wrapper = cached_sql_widgets

        assert await wrapper.names_with("a") == ["a"]
        assert await wrapper.names_with("a") == ["a"]

        assert len(repository.sessions_seen) == 1

    @pytest.mark.asyncio
    async def test_a_read_inside_a_unit_of_work_is_not_cached(
        self,
        cached_sql_widgets: tuple[
            ROW_A,
            SCOPE_A,
            SCOPE_B,
            ScopedRepository,
            SessionScopedWidgetRepository,
            CachedRepository[AcmeCacheWidget, Any, Any, int],
        ],
    ) -> None:
        repository, wrapper = cached_sql_widgets

        await wrapper.names_with("a")
        async with SQLAlchemyUnitOfWork(repository.session_manager) as unit_of_work:
            session = unit_of_work.session
            await wrapper.names_with("a")

        opened, enlisted = repository.sessions_seen
        assert opened is not session
        assert enlisted is session
