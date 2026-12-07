"""PostgreSQL repository writes, session ownership, and mutation delivery."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from datetime import datetime

import pytest
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.errors import Conflict, InvalidValue, ScopeOwnershipError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import OnConflict
from loom.core.stores.uow.alone import single_store
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make

from ._doubles import (
    AcmeBulkSku,
    AcmeBulkTag,
    CreateSku,
    CreateTag,
    GeneratedRow,
    NestedWriteRepository,
    NotedTag,
    RejectedWrite,
    SessionProbe,
    TransactionTrace,
)

pytestmark = pytest.mark.integration


class TestPostgresWriteResults:
    async def test_generated_keys_preserve_order_without_insertmanyvalues(
        self, unordered_tags: SQLAlchemyRepository[AcmeBulkTag, int]
    ) -> None:
        created = await unordered_tags.create_many([{"label": "first"}, {"label": "second"}])

        assert ([(row.id, row.label) for row in created], await unordered_tags.count()) == (
            [(1, "first"), (2, "second")],
            2,
        )

    async def test_collected_create_accepts_deep_json(
        self, bulk_manager: SessionManager, tags: SQLAlchemyRepository[AcmeBulkTag, int]
    ) -> None:
        value = json.loads("[" * 600 + "0" + "]" * 600)
        async with single_store(DEFAULT_STORE, SQLAlchemyUnitOfWork(bulk_manager)) as scope:
            scope.mutations = []
            await tags.create({"label": "deep", "attributes": {"nested": value}})

        (mutation,) = scope.mutations
        assert mutation.ids == (1,)

    async def test_enlisted_empty_patch_runs_the_default_projection(
        self, bulk_manager: SessionManager, noted_tags: SQLAlchemyRepository[NotedTag, int]
    ) -> None:
        async with SQLAlchemyUnitOfWork(bulk_manager):
            loaded = await noted_tags.get_by_id(1)
            patched = await noted_tags.update(1, {})

        assert (loaded.has_notes, patched.has_notes) == (True, True)

    async def test_enlisted_empty_patch_reads_an_expired_column(
        self, bulk_manager: SessionManager, skus: SQLAlchemyRepository[AcmeBulkSku, int]
    ) -> None:
        async with SQLAlchemyUnitOfWork(bulk_manager) as owner:
            await skus.create({"id": 1, "code": "original"})
            session = owner.session
            assert session is not None
            obj = await session.get(get_compiled(AcmeBulkSku), 1)
            session.expire(obj, ["code"])

            patched = await skus.update(1, {})

        assert patched.code == "original"


class TestPostgresCreateManyIgnore:
    async def test_default_rows_skip_only_the_generated_key_collision(
        self, generated_rows: SQLAlchemyRepository[GeneratedRow, int]
    ) -> None:
        await generated_rows.create({"id": 1})
        created = await generated_rows.create_many([{}, {}], on_conflict=OnConflict.IGNORE)

        assert ([row.id for row in created], await generated_rows.count()) == ([2], 2)

    async def test_default_rows_raise_on_a_secondary_unique_violation(
        self, generated_rows: SQLAlchemyRepository[GeneratedRow, int]
    ) -> None:
        with pytest.raises(Conflict, match="created_at"):
            await generated_rows.create_many([{}, {}], on_conflict=OnConflict.IGNORE)

        assert await generated_rows.count() == 0

    async def test_overlapping_keys_insert_only_new_rows_in_input_order(
        self, skus: SQLAlchemyRepository[AcmeBulkSku, int], reversed_sku_returning: None
    ) -> None:
        await skus.create_many([make(CreateSku, id=1, code="a"), make(CreateSku, id=2, code="b")])

        created = await skus.create_many(
            [
                make(CreateSku, id=4, code="d"),
                make(CreateSku, id=1, code="a"),
                make(CreateSku, id=3, code="c"),
                make(CreateSku, id=2, code="b"),
                make(CreateSku, id=3, code="z"),
            ],
            on_conflict=OnConflict.IGNORE,
        )

        assert [(item.id, item.code) for item in created] == [(4, "d"), (3, "c")]
        assert await skus.count() == 4

    @pytest.mark.parametrize(
        ("batch", "error", "match", "sessions"),
        [
            pytest.param(
                [make(CreateSku, id=5, code="e"), make(CreateSku, id=6)],
                InvalidValue,
                "code",
                0,
                id="C1",
            ),
            pytest.param([make(CreateSku, id=5, code="a")], Conflict, "code", 1, id="G2b"),
        ],
    )
    async def test_invalid_batch_keeps_only_the_existing_row(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        batch: list[CreateSku],
        error: type[Exception],
        match: str,
        sessions: int,
        session_probe: SessionProbe,
    ) -> None:
        await skus.create({"id": 1, "code": "a"})
        session_probe.closed.clear()
        session_probe.sessions.clear()

        with pytest.raises(error, match=match):
            await skus.create_many(batch, on_conflict=OnConflict.IGNORE)

        assert (len(session_probe.sessions), session_probe.closed, session_probe.loans) == (
            sessions,
            session_probe.sessions,
            0,
        )
        assert await skus.count() == 1


_NEW_TAG = make(CreateTag, label="new")
_MIXED_TAGS = [
    make(CreateTag, label="a"),
    make(CreateTag, label="b"),
    make(CreateTag, label="c", id=20),
    make(CreateTag, label="d"),
]
_CHUNKED_TAGS = [make(CreateTag, id=key, label=f"tag-{key}") for key in (5, 3, 9, 1, 7)]
_MIXED_RESULT = [(1, "a"), (2, "b"), (20, "c"), (3, "d")]
_CHUNKED_RESULT = [(5, "tag-5"), (3, "tag-3"), (9, "tag-9"), (1, "tag-1"), (7, "tag-7")]


class TestPostgresWriteSessions:
    @pytest.mark.parametrize(
        ("tag_insert", "insert_path", "expected", "sessions", "returning", "trace"),
        [
            pytest.param(
                _NEW_TAG,
                "normal",
                [(1, "new")],
                1,
                1,
                ["BEGIN", "INSERT", "COMMIT"],
                id="create",
            ),
            pytest.param(
                ([_NEW_TAG], OnConflict.ERROR),
                "normal",
                [(1, "new")],
                1,
                1,
                ["BEGIN", "INSERT", "COMMIT"],
                id="singleton",
            ),
            pytest.param(([], OnConflict.ERROR), "normal", [], 0, 0, [], id="empty-batch"),
            pytest.param(
                make(CreateTag, label="reselected", id=7),
                "fallback",
                [(7, "RESELECTED")],
                1,
                0,
                ["BEGIN", "INSERT", "SELECT", "COMMIT"],
                id="fallback",
            ),
            pytest.param(
                (_MIXED_TAGS, OnConflict.ERROR),
                "normal",
                _MIXED_RESULT,
                1,
                3,
                ["BEGIN", "INSERT", "INSERT", "INSERT", "COMMIT"],
                id="mixed",
            ),
            pytest.param(
                (_MIXED_TAGS, OnConflict.IGNORE),
                "normal",
                _MIXED_RESULT,
                1,
                4,
                ["BEGIN", "INSERT", "INSERT", "INSERT", "INSERT", "COMMIT"],
                id="mixed-ignore",
            ),
            pytest.param(
                (_CHUNKED_TAGS, OnConflict.ERROR),
                "chunked",
                _CHUNKED_RESULT,
                1,
                3,
                ["BEGIN", "INSERT", "INSERT", "INSERT", "COMMIT"],
                id="chunked",
            ),
            pytest.param(
                (_CHUNKED_TAGS, OnConflict.IGNORE),
                "chunked",
                _CHUNKED_RESULT,
                1,
                3,
                ["BEGIN", "INSERT", "INSERT", "INSERT", "COMMIT"],
                id="chunked-ignore",
            ),
        ],
        indirect=["tag_insert", "insert_path"],
    )
    async def test_insert_session_and_readback(
        self,
        tag_insert: Callable[[], Awaitable[tuple[AcmeBulkTag, ...]]],
        insert_path: None,
        expected: list[tuple[int, str]],
        sessions: int,
        returning: int,
        trace: list[str],
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        created = await tag_insert()

        assert [(row.id, row.label) for row in created] == expected
        assert all(isinstance(row.created_at, datetime) for row in created)
        assert (len(session_probe.sessions), session_probe.closed, session_probe.loans) == (
            sessions,
            session_probe.sessions,
            0,
        )
        assert [statement.split(maxsplit=1)[0] for statement in statements] == trace
        assert sum("RETURNING" in statement for statement in statements) == returning

    async def test_unencodable_last_item_opens_no_session(
        self,
        tags: SQLAlchemyRepository[AcmeBulkTag, int],
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        with pytest.raises(TypeError, match="Encoding objects of type object is unsupported"):
            await tags.create_many(
                [{"label": "valid"}, {"label": "invalid", "attributes": {"value": object()}}]
            )

        assert (session_probe.sessions, session_probe.peak, statements) == ([], 0, [])

    async def test_empty_patch_standalone_opens_one_read_only_session(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        assert await skus.update(1, {}) is None

        assert (len(session_probe.sessions), session_probe.closed) == (
            1,
            session_probe.sessions,
        )
        assert [statement.split(maxsplit=1)[0] for statement in statements] == ["BEGIN", "SELECT"]

    @pytest.mark.parametrize("write_owner", ["standalone", "enlisted"], indirect=True)
    async def test_nested_create_is_rolled_back_by_the_session_owner(
        self,
        nested_writes: NestedWriteRepository,
        session_probe: SessionProbe,
        write_owner: AbstractAsyncContextManager[object],
    ) -> None:
        async with asyncio.timeout(2):
            with pytest.raises(RejectedWrite, match="outer write rejected"):
                async with write_owner:
                    await nested_writes.create_then_reject()

            assert session_probe.sessions == session_probe.closed
            assert len(session_probe.sessions) == 1
            assert session_probe.loans == 0
            assert await nested_writes.count() == 0

    @pytest.mark.parametrize("write_owner", ["standalone", "enlisted"], indirect=True)
    async def test_second_cancellation_cannot_abandon_close(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        session_probe: SessionProbe,
        write_owner: AbstractAsyncContextManager[object],
        blocked_insert: AsyncConnection,
    ) -> None:
        session_probe.allow_close.clear()

        async def write() -> None:
            async with write_owner:
                await skus.create({"id": 1, "code": "cancelled"})

        async with asyncio.timeout(5):
            task = asyncio.create_task(write())
            await session_probe.wait_for_blocked_insert(blocked_insert)
            task.cancel()
            await session_probe.close_started.wait()
            task.cancel()
            await asyncio.sleep(0)
            session_probe.allow_close.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert session_probe.loans == 0
            assert session_probe.closed == session_probe.sessions
            assert len(session_probe.closed) == 1

            assert await skus.count() == 0

    async def test_empty_patch_uses_the_caller_session_and_leaves_no_event(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        bulk_manager: SessionManager,
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        async with single_store(DEFAULT_STORE, SQLAlchemyUnitOfWork(bulk_manager)) as scope:
            await skus.create({"id": 1, "code": "uncommitted"})
            session = bulk_manager.active_session
            assert session is not None
            obj = await session.get(get_compiled(AcmeBulkSku), 1)
            assert obj is not None
            obj.code = "pending"
            scope.mutations = []
            statements.clear()

            row = await skus.update(1, {})

            assert row is not None
            assert (
                row.code,
                len(session_probe.sessions),
                session_probe.closed,
                [sql for sql in statements if sql.startswith(("INSERT", "UPDATE"))],
                scope.mutations,
                session_probe.loans,
            ) == ("pending", 1, [], [], [], 1)

    async def test_update_refreshes_the_existing_orm_instance(
        self,
        bulk_manager: SessionManager,
        tags: SQLAlchemyRepository[AcmeBulkTag, int],
        session_probe: SessionProbe,
    ) -> None:
        async with SQLAlchemyUnitOfWork(bulk_manager) as uow:
            created = await tags.create({"label": "original"})
            session = uow.session
            assert session is not None
            obj = await session.get(get_compiled(AcmeBulkTag), created.id)
            assert obj is not None
            assert isinstance(created.created_at, datetime)
            assert await tags.get_by_id(created.id) == created

            await tags.update(created.id, {"label": "revised"})

            assert (obj.label, obj.id, len(session_probe.sessions), session_probe.closed) == (
                "revised",
                1,
                1,
                [],
            )

    async def test_concurrent_tasks_own_independent_transactions(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        bulk_manager: SessionManager,
        session_probe: SessionProbe,
    ) -> None:
        barrier = asyncio.Barrier(4)

        async def write(key: int) -> tuple[object, ...]:
            async with single_store(DEFAULT_STORE, SQLAlchemyUnitOfWork(bulk_manager)) as scope:
                scope.mutations = []
                await barrier.wait()
                await skus.create({"id": key, "code": f"sku-{key}"})
                return tuple(event.ids for event in scope.mutations)

        async with asyncio.timeout(5):
            events = await asyncio.gather(*(write(key) for key in (1, 2, 3, 4)))

        assert events == [((1,),), ((2,),), ((3,),), ((4,),)]
        assert (session_probe.peak, session_probe.loans, len(session_probe.closed)) == (1, 0, 4)

    async def test_inherited_scope_refuses_child_before_driver_io(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        bulk_manager: SessionManager,
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        async with single_store(DEFAULT_STORE, SQLAlchemyUnitOfWork(bulk_manager)) as scope:
            scope.mutations = []

            with pytest.raises(ScopeOwnershipError, match="task other than the one that owns it"):
                await asyncio.create_task(skus.create({"id": 1, "code": "child"}))

            assert (statements, scope.mutations, session_probe.loans) == ([], [], 0)


class TestPostgresMutationDelivery:
    async def test_nested_transactions_deliver_tags_in_commit_order(
        self, transaction_trace: TransactionTrace
    ) -> None:
        await transaction_trace.outer()

        assert transaction_trace.trace == [
            "commit",
            "cache",
            "cache",
            "publish",
            "hook",
            "tagged-cache",
        ]
        assert [event.tags for event in transaction_trace.events] == [
            frozenset(
                {"loom_it_bulk_skus:list", "loom_it_bulk_skus:id:1", "loom_it_bulk_skus:code:outer"}
            ),
            frozenset(
                {"loom_it_bulk_skus:list", "loom_it_bulk_skus:id:2", "loom_it_bulk_skus:code:inner"}
            ),
        ]

    async def test_nested_transactions_discard_delivery_on_rollback(
        self, transaction_trace: TransactionTrace
    ) -> None:
        with pytest.raises(RejectedWrite, match="outer write rejected"):
            await transaction_trace.reject()

        assert transaction_trace.trace == ["rollback"]
