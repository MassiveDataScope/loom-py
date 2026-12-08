"""Cache visibility and transaction-local settings for decorated PostgreSQL reads."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, nullcontext

import pytest
from msgspec import UNSET, UnsetType
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.authz.elevation import ReadOnlyElevation
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import NestedElevation, ScopeOwnershipError, UndeclaredStoreWrite
from loom.core.stores.elevation import ScopedElevationSink
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from tests.integration.support.scope_doubles import Run

from ._doubles import (
    ELEVATION_STATE,
    ENTRY,
    AuditEntry,
    CacheReads,
    CrossStoreAuditEntries,
    DecoratedProbe,
    ElevationRead,
    Entries,
    RestrictedNotes,
)

pytestmark = pytest.mark.integration


class TestCustomCachedReads:
    @pytest.mark.parametrize(
        "call",
        [CacheReads.twice, CacheReads.in_read_only_use_case],
        ids=["top-level", "read-only-use-case"],
    )
    async def test_cold_then_warm_without_a_held_session(
        self,
        cache_reads: CacheReads,
        call: Callable[[CacheReads], Awaitable[tuple[int, int]]],
    ) -> None:
        result = await call(cache_reads)
        key = (
            "decorator_audit:custom:count_with_entries:"
            "57db4873a7fd365a95cf16276a31da80c62485035931dbf94b955d6845c8c6cd"
            ":deps=39d456ec24236014:scope="
        )

        assert (
            result,
            cache_reads.budgets(),
            cache_reads.cache.activity(),
            cache_reads.cache.lookups,
            cache_reads.query_selects,
            len(cache_reads.b.tasks),
            cache_reads.b.tasks[0] is not asyncio.current_task(),
        ) == ((1, 1), ((1, 1), (1, 1)), (2, 1), [key, key], [(1, 1), (0, 0)], 1, True)

    @pytest.mark.parametrize("cache_prepared", [False, True], indirect=True, ids=["cold", "warm"])
    @pytest.mark.parametrize("supplied", [AsyncSession, nullcontext], ids=["session", "none"])
    async def test_decorated_query_refuses_an_explicit_session_before_io(
        self,
        cache_prepared: CacheReads,
        supplied: Callable[[], AbstractAsyncContextManager[AsyncSession | None]],
    ) -> None:
        reads = cache_prepared
        generations = reads.cache.generations
        before = reads.budgets(), reads.cache.activity(), generations.tag_multi_get_calls

        async with supplied() as session:
            with pytest.raises(TypeError, match="^unexpected keyword argument 'session'$"):
                await reads.cached_b.count_with_entries("query", session=session)

        assert (reads.budgets(), reads.cache.activity(), generations.tag_multi_get_calls) == before

    @pytest.mark.parametrize("cache_prepared", [False, True], indirect=True, ids=["cold", "warm"])
    @pytest.mark.parametrize(
        ("call", "expected"),
        [
            pytest.param(CacheReads.in_joined_writer, 2, id="writer"),
            pytest.param(CacheReads.in_owning_reader, 1, id="owning-reader"),
            pytest.param(CacheReads.in_held_reader, 2, id="held-reader"),
        ],
    )
    async def test_bypasses_cache_inline_while_the_task_holds_a_session(
        self,
        cache_prepared: CacheReads,
        call: Callable[[CacheReads, str], Awaitable[int]],
        expected: int,
    ) -> None:
        cache_reads = cache_prepared
        before_a, before_b = cache_reads.budgets()
        activity = cache_reads.cache.activity()
        cache_reads.b.tasks.clear()

        count = await call(cache_reads, "query")

        assert count == expected
        assert cache_reads.b.tasks == [asyncio.current_task()]
        assert cache_reads.cache.activity() == activity
        assert cache_reads.query_selects[-1] == (1, 1)
        assert cache_reads.budgets() == (
            (before_a[0] + 1, before_a[1] + 1),
            (before_b[0] + 1, before_b[1] + 1),
        )

    async def test_undecorated_query_can_still_take_an_explicit_session(
        self, cache_reads: CacheReads
    ) -> None:
        query = cache_reads.cached_b.optional_session
        assert await query("first") == 0
        activity = cache_reads.cache.activity()

        async with cache_reads.b.session_manager.session() as session:
            assert await query("first", session=session) == 1

        assert cache_reads.cache.activity() == activity
        assert cache_reads.b.tasks[-1] is asyncio.current_task()
        assert cache_reads.budgets() == ((0, 0), (1, 1))


class TestBuiltInCachedReads:
    async def test_store_local_loader_can_use_the_cache_inside_another_stores_writer(
        self, seeded_cache_reads: CacheReads
    ) -> None:
        reads = seeded_cache_reads
        async with SQLAlchemyUnitOfWork(reads.a.session_manager):
            await reads.a.count()
            before = reads.budgets()
            cold = await reads.cached_b.get_by_id(ENTRY["id"])
            after_cold = reads.budgets()
            warm = await reads.cached_b.get_by_id(ENTRY["id"])

        assert cold == warm == make(AuditEntry, **ENTRY)
        assert after_cold == (before[0], (before[1][0] + 1, before[1][1] + 1))
        assert reads.budgets() == after_cold

    @pytest.mark.parametrize(
        "cache_reads", [CrossStoreAuditEntries], indirect=True, ids=["cross-store-loader"]
    )
    async def test_cold_overridden_loader_refuses_the_callers_store(
        self, seeded_cache_reads: CacheReads
    ) -> None:
        reads = seeded_cache_reads
        async with SQLAlchemyUnitOfWork(reads.a.session_manager):
            await reads.a.count()
            before = reads.budgets()
            with pytest.raises(ScopeOwnershipError, match="task other than"):
                await reads.cached_b.get_by_id(ENTRY["id"])
        assert reads.budgets() == before


class TestEmptyPatches:
    @pytest.mark.parametrize("no_autoflush", [True, False], ids=["no-autoflush", "autoflush"])
    @pytest.mark.parametrize(
        ("state", "has_notes"),
        [
            pytest.param("pending-pk", UNSET, id="pending-pk"),
            pytest.param("pending-label", UNSET, id="pending-label"),
            pytest.param("expired-column", UNSET, id="expired-column"),
            pytest.param("default-projection", True, id="default-projection"),
        ],
    )
    async def test_empty_patch_matches_read_in_the_decorated_writers_session(
        self,
        projected_entry: tuple[Entries, DecoratedProbe],
        state: str,
        no_autoflush: bool,
        has_notes: bool | UnsetType,
    ) -> None:
        repo, probe = projected_entry
        before = probe.budget()

        patch = await repo.patch_trial(probe, state, no_autoflush, repo.patch)
        read = await repo.patch_trial(probe, state, no_autoflush, repo.get_by_id)

        assert patch == read
        assert getattr(patch[0], "has_notes", UNSET) is has_notes
        assert patch[2:] == (False, [])
        assert probe.budget() == (before[0] + 2, before[1] + 2)

    @pytest.mark.parametrize(
        ("owner", "inside", "outside"),
        [
            pytest.param("writer", (), ("commit", "cache"), id="writer"),
            pytest.param("owning-reader", ("cache",), ("cache",), id="owning-reader"),
            pytest.param("held-reader", (), ("commit",), id="held-reader"),
        ],
    )
    async def test_cached_empty_patch_obeys_the_channel_of_its_owner(
        self,
        seeded_cache_reads: CacheReads,
        owner: str,
        inside: tuple[str, ...],
        outside: tuple[str, ...],
    ) -> None:
        reads = seeded_cache_reads

        async def patch() -> None:
            await reads.patch()
            assert tuple(reads.trace) == inside

        async def writing() -> None:
            await reads.b.patch_in_writer(patch)

        async def owning() -> None:
            await reads.b.during_read(patch)

        async def held() -> None:
            async with SQLAlchemyUnitOfWork(reads.a.session_manager):
                await reads.a.count()
                await reads.b.during_read(patch)

        before_a, before_b = reads.budgets()
        await {"writer": writing, "owning-reader": owning, "held-reader": held}[owner]()

        assert tuple(reads.trace) == outside
        assert reads.probe_b.budget() == (before_b[0] + 1, before_b[1] + 1)
        added_a = int(owner == "held-reader")
        assert reads.probe_a.budget() == (before_a[0] + added_a, before_a[1] + added_a)


class TestHeldElevation:
    @pytest.mark.usefixtures("notes_identity")
    async def test_grant_before_begin_lives_through_later_reads_in_the_execution(
        self,
        entries: tuple[Entries, DecoratedProbe],
        restricted_notes: tuple[RestrictedNotes, DecoratedProbe, str, ScopedElevationSink],
    ) -> None:
        a, probe_a = entries
        notes, probe_b, role, sink = restricted_notes
        executor = UseCaseExecutor(UseCaseCompiler(), elevation_sink=sink)

        async def read_with_grant() -> ElevationRead:
            await notes.grant()
            before_b = probe_b.budget()

            held = await notes.inspect_read()

            assert probe_b.budget() == (before_b[0] + 1, before_b[1] + 1)
            assert await notes.count() == 2
            with pytest.raises(NestedElevation):
                await executor.execute(Run(notes.count), read_only=True)
            return held

        async with SQLAlchemyUnitOfWork(a.session_manager):
            baseline = await notes.count()
            held = await executor.execute(Run(read_with_grant))
            after = await notes.count()

        async with notes.session_manager.engine.connect() as conn:
            pooled = tuple((await conn.execute(ELEVATION_STATE)).one())

        assert (baseline, held.flag, held.visible, after) == (1, "on", 2, 1)
        assert pooled == (held.pid, role, role, "")
        assert probe_a.budget() == (1, 0)

    @pytest.mark.usefixtures("notes_identity")
    async def test_grant_updates_and_clears_the_open_held_transaction(
        self,
        entries: tuple[Entries, DecoratedProbe],
        restricted_notes: tuple[RestrictedNotes, DecoratedProbe, str, ScopedElevationSink],
    ) -> None:
        a, probe_a = entries
        notes, probe_b, role, sink = restricted_notes
        executor = UseCaseExecutor(UseCaseCompiler(), elevation_sink=sink)

        async with SQLAlchemyUnitOfWork(a.session_manager):
            before, during, after = await notes.grant_in_read(sink)
            assert probe_b.budget() == (1, 1)
            assert await notes.count() == 1

            async def cannot_elevate_from_nested_execution() -> None:
                with pytest.raises(UndeclaredStoreWrite, match="read-only"):
                    await executor.execute(Run(notes.grant))
                with pytest.raises(ReadOnlyElevation, match="editor"):
                    await executor.execute(Run(notes.grant), read_only=True)

            await notes.during_read(cannot_elevate_from_nested_execution)

        async with notes.session_manager.engine.connect() as conn:
            pooled = tuple((await conn.execute(ELEVATION_STATE)).one())

        assert (before, during, after) == (
            ElevationRead(before.pid, role, role, "", 1),
            ElevationRead(before.pid, role, role, "on", 2),
            ElevationRead(before.pid, role, role, "", 1),
        )
        assert pooled == (before.pid, role, role, "")
        assert probe_a.budget() == (1, 0)
