"""``create_many`` on Postgres: ``IGNORE`` skips existing keys only; chunks share a transaction."""

from __future__ import annotations

import asyncio
import math
from contextlib import nullcontext
from datetime import datetime
from typing import Any

import pytest

from loom.core.errors import Conflict, InvalidValue, ScopeOwnershipError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec, OnConflict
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
    RejectedWrite,
    SessionProbe,
    TransactionTrace,
)

pytestmark = pytest.mark.integration


class TestPostgresCreateManyOrder:
    @pytest.mark.parametrize("on_conflict", list(OnConflict))
    async def test_generated_and_explicit_keys_keep_input_order(
        self,
        bulk_manager: SessionManager,
        on_conflict: OnConflict,
        ephemeral_cursor_codec: CursorCodec,
        session_probe: SessionProbe,
    ) -> None:
        tags: SQLAlchemyRepository[AcmeBulkTag, int] = SQLAlchemyRepository(
            session_manager=bulk_manager,
            model=AcmeBulkTag,
            cursor_codec=ephemeral_cursor_codec,
        )
        explicit = 20

        created = await tags.create_many(
            [
                make(CreateTag, label="a"),
                make(CreateTag, label="b", id=explicit),
                make(CreateTag, label="c"),
            ],
            on_conflict=on_conflict,
        )

        assert [item.label for item in created] == ["a", "b", "c"]
        assert [item.id for item in created] == [1, 20, 2]
        assert len(session_probe.closed) == len(session_probe.sessions) == 1


class TestPostgresCreateManyIgnore:
    async def test_default_rows_skip_only_the_generated_key_collision(
        self, bulk_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        rows: SQLAlchemyRepository[GeneratedRow, int] = SQLAlchemyRepository(
            bulk_manager, GeneratedRow, cursor_codec=ephemeral_cursor_codec
        )
        await rows.create({"id": 1})

        created = await rows.create_many([{}, {}], on_conflict=OnConflict.IGNORE)

        assert ([row.id for row in created], await rows.count()) == ([2], 2)

    async def test_default_rows_raise_on_a_secondary_unique_violation(
        self, bulk_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        rows: SQLAlchemyRepository[GeneratedRow, int] = SQLAlchemyRepository(
            bulk_manager, GeneratedRow, cursor_codec=ephemeral_cursor_codec
        )

        with pytest.raises(Conflict, match="created_at"):
            await rows.create_many([{}, {}], on_conflict=OnConflict.IGNORE)

        assert await rows.count() == 0

    async def test_overlapping_keys_insert_only_new_rows_in_input_order(
        self, skus: SQLAlchemyRepository[AcmeBulkSku, int]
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


class TestPostgresCreateManyChunks:
    @pytest.mark.parametrize("on_conflict", list(OnConflict))
    async def test_batch_above_the_chunk_emits_one_insert_per_chunk_in_one_transaction(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        bulk_manager: SessionManager,
        statements: list[str],
        monkeypatch: pytest.MonkeyPatch,
        session_probe: SessionProbe,
        on_conflict: OnConflict,
    ) -> None:
        monkeypatch.setattr(bulk_manager.engine.dialect, "insertmanyvalues_max_parameters", 4)
        batch = [make(CreateSku, id=key, code=f"c-{key}") for key in (5, 3, 9, 1, 7)]

        created = await skus.create_many(batch, on_conflict=on_conflict)

        inserts = [statement for statement in statements if statement.startswith("INSERT")]
        assert [item.id for item in created] == [5, 3, 9, 1, 7]
        assert len(inserts) == math.ceil(len(batch) / 2)
        assert [s for s in statements if not s.startswith("INSERT")] == ["BEGIN", "COMMIT"]
        assert len(session_probe.sessions) == len(session_probe.closed) == 1


class TestPostgresWriteSessions:
    @pytest.mark.parametrize(
        ("write", "expected"),
        [
            pytest.param(lambda repo: repo.create({"id": 1, "code": "new"}), 1, id="create"),
            pytest.param(
                lambda repo: repo.create_many([{"id": 1, "code": "new"}]), 1, id="singleton"
            ),
            pytest.param(lambda repo: repo.create_many([]), 0, id="empty-batch"),
        ],
    )
    async def test_create_and_singleton_use_one_returning_session(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        write: Any,
        expected: int,
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        await write(skus)

        assert (len(session_probe.sessions), session_probe.closed, session_probe.loans) == (
            expected,
            session_probe.sessions,
            0,
        )
        assert sum("RETURNING" in statement for statement in statements) == expected

    async def test_unencodable_last_item_opens_no_session(
        self,
        bulk_manager: SessionManager,
        ephemeral_cursor_codec: CursorCodec,
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        tags = SQLAlchemyRepository[AcmeBulkTag, int](
            bulk_manager, AcmeBulkTag, cursor_codec=ephemeral_cursor_codec
        )

        with pytest.raises(TypeError, match="Encoding objects of type object is unsupported"):
            await tags.create_many(
                [{"label": "valid"}, {"label": "invalid", "attributes": {"value": object()}}]
            )

        assert (session_probe.sessions, session_probe.peak, statements) == ([], 0, [])

    async def test_fallback_readback_uses_the_insert_session(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        bulk_manager: SessionManager,
        session_probe: SessionProbe,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(bulk_manager.engine.dialect, "insert_returning", False)

        created = await skus.create({"id": 1, "code": "reselected"})

        assert (created.code, len(session_probe.sessions), session_probe.closed) == (
            "reselected",
            1,
            session_probe.sessions,
        )

    async def test_empty_patch_standalone_opens_one_read_only_session(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        session_probe: SessionProbe,
        statements: list[str],
    ) -> None:
        assert await skus.update(1, {}) is None

        assert (len(session_probe.sessions), session_probe.closed, statements) == (
            1,
            session_probe.sessions,
            ["BEGIN"],
        )

    @pytest.mark.parametrize("owner", ["standalone", "enlisted", "explicit"])
    async def test_nested_create_is_rolled_back_by_the_session_owner(
        self,
        nested_writes: NestedWriteRepository,
        bulk_manager: SessionManager,
        session_probe: SessionProbe,
        owner: str,
    ) -> None:
        contexts = {
            "standalone": nullcontext(),
            "enlisted": SQLAlchemyUnitOfWork(bulk_manager),
            "explicit": bulk_manager.session(),
        }
        async with asyncio.timeout(2):
            with pytest.raises(RejectedWrite, match="outer write rejected"):
                async with contexts[owner] as caller:
                    options = {"session": caller} if owner == "explicit" else {}
                    await nested_writes.create_then_reject(**options)

            assert session_probe.sessions == session_probe.closed
            assert len(session_probe.sessions) == 1
            assert session_probe.loans == 0
            assert await nested_writes.count() == 0

    @pytest.mark.parametrize("enlisted", [False, True], ids=["standalone", "enlisted"])
    async def test_second_cancellation_cannot_abandon_close(
        self,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        bulk_manager: SessionManager,
        session_probe: SessionProbe,
        enlisted: bool,
    ) -> None:
        session_probe.pause_write = True
        session_probe.allow_close.clear()

        async def write() -> None:
            async with SQLAlchemyUnitOfWork(bulk_manager) if enlisted else nullcontext():
                await skus.create({"id": 1, "code": "cancelled"})

        async with asyncio.timeout(5):
            task = asyncio.create_task(write())
            await session_probe.write_started.wait()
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

            session_probe.pause_write = False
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
            scope.mutations = []
            statements.clear()

            row = await skus.update(1, {})

            assert row is not None
            assert (
                row.code,
                len(session_probe.sessions),
                session_probe.closed,
                statements,
                scope.mutations,
                session_probe.loans,
            ) == ("uncommitted", 1, [], [], [], 1)

    async def test_update_refreshes_the_existing_orm_instance(
        self,
        bulk_manager: SessionManager,
        ephemeral_cursor_codec: CursorCodec,
        session_probe: SessionProbe,
    ) -> None:
        tags = SQLAlchemyRepository[AcmeBulkTag, int](
            bulk_manager, AcmeBulkTag, cursor_codec=ephemeral_cursor_codec
        )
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
    @pytest.mark.parametrize(
        ("reject", "expected"),
        [
            pytest.param(
                False, ["commit", "cache", "cache", "publish", "hook", "tagged-cache"], id="commit"
            ),
            pytest.param(True, ["rollback"], id="rollback"),
        ],
    )
    async def test_nested_transactions_deliver_in_commit_order(
        self, transaction_trace: TransactionTrace, reject: bool, expected: list[str]
    ) -> None:
        outcome = (
            pytest.raises(RejectedWrite, match="outer write rejected") if reject else nullcontext()
        )
        with outcome:
            await transaction_trace.outer(reject)

        assert transaction_trace.trace == expected

    async def test_hook_receives_tags_from_returned_rows(
        self, transaction_trace: TransactionTrace
    ) -> None:
        await transaction_trace.outer(False)

        assert [event.tags for event in transaction_trace.events] == [
            frozenset(
                {"loom_it_bulk_skus:list", "loom_it_bulk_skus:id:1", "loom_it_bulk_skus:code:outer"}
            ),
            frozenset(
                {"loom_it_bulk_skus:list", "loom_it_bulk_skus:id:2", "loom_it_bulk_skus:code:inner"}
            ),
        ]
