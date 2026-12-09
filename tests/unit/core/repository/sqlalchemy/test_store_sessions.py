"""Each store reads its own session through the invocation scope (ADR 0008, D5).

Two SQLite stores of the same backend run in one invocation: the session a
store's manager, its ``@transactional`` services and its elevation sink see
is always the one its own participant holds, never the other store's.
"""

from __future__ import annotations

import asyncio
from contextlib import AbstractAsyncContextManager, suppress
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import QueuePool

from loom.core.command import Command
from loom.core.errors import (
    Conflict,
    ScopeOwnershipError,
    UndeclaredStoreWrite,
)
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import CursorCodec, PageParams
from loom.core.stores.uow.coordinator import ROLLBACK_TIMEOUT_S, OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.sqlalchemy.event import SqlalchemyEvent
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.rls import SQLAlchemyStoreElevation
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from loom.testing import make
from tests.helpers.driver_errors import ROW_VALUE
from tests.helpers.loggers import CapturedLog
from tests.helpers.persistence import SessionManagerAt

from ._doubles import _COUNT, _INSERT, AUDIT, _AuditRows, _InvocationFailed, _Row, _Stores


class _AuditService:
    def __init__(self, session_manager: SessionManager) -> None:
        self.session_manager = session_manager
        self.sessions: list[object] = []

    @transactional
    async def record(self) -> None:
        self.sessions.append(self.session_manager.active_session)


class TestTransactional:
    async def test_it_joins_the_participant_of_its_own_store(self, stores: _Stores) -> None:
        service = _AuditService(stores.audit)

        async with stores.joined_execution() as scope:
            await service.record()
            expected = scope.participants[AUDIT].handle

        assert service.sessions == [expected]

    async def test_a_store_outside_the_frame_is_refused(self, stores: _Stores) -> None:
        service = _AuditService(stores.audit)

        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE)),
        ):
            with pytest.raises(UndeclaredStoreWrite, match="'audit'"):
                await service.record()

        assert service.sessions == []

    async def test_a_store_that_is_not_enlisted_is_refused_even_without_a_frame(
        self, stores: _Stores
    ) -> None:
        service = _AuditService(stores.audit)

        async with InvocationScope.open(stores.coordinator()):
            with pytest.raises(UndeclaredStoreWrite, match="'audit'.*this invocation"):
                await service.record()

        assert service.sessions == []

    async def test_without_any_store_enlisted_the_refusal_says_so(self, stores: _Stores) -> None:
        service = _AuditService(stores.audit)

        async with InvocationScope.open(stores.coordinator()):
            with pytest.raises(UndeclaredStoreWrite, match="with no store enlisted"):
                await service.record()

    async def test_the_refusal_names_the_stores_this_invocation_enlisted(
        self, stores: _Stores
    ) -> None:
        service = _AuditService(stores.audit)

        async with InvocationScope.open(stores.coordinator()) as scope:
            await scope.coordinator.enlist(scope, DEFAULT_STORE)
            with pytest.raises(UndeclaredStoreWrite, match="enlisted only store default$"):
                await service.record()

    async def test_the_refusal_never_prints_the_url_s_query(
        self, stores: _Stores, session_manager_at: SessionManagerAt
    ) -> None:
        url = "postgresql+asyncpg://loom@db.internal/audit?sslpassword=hunter2"
        manager = session_manager_at(url, store=AUDIT)
        service = _AuditService(manager)

        async with InvocationScope.open(stores.coordinator()):
            with pytest.raises(UndeclaredStoreWrite) as raised:
                await service.record()

        assert "hunter2" not in str(raised.value)

    async def test_a_gather_child_is_refused(self, stores: _Stores) -> None:
        service = _AuditService(stores.default)

        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE)),
        ):
            child = asyncio.gather(service.record())
            with pytest.raises(ScopeOwnershipError):
                await child

    async def test_outside_an_invocation_it_runs_in_one_of_its_own_store(
        self, stores: _Stores
    ) -> None:
        service = _AuditService(stores.audit)

        await service.record()

        assert len(service.sessions) == 1
        assert service.sessions[0] is not None


class TestElevationSink:
    async def test_a_store_sees_the_transaction_of_its_own_store_only(
        self, stores: _Stores
    ) -> None:
        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE)),
        ):
            await stores.begin_transaction(DEFAULT_STORE)
            seen = (
                SQLAlchemyStoreElevation(stores.default).in_transaction(),
                SQLAlchemyStoreElevation(stores.audit).in_transaction(),
            )

        assert seen == (True, False)

    @pytest.mark.parametrize(
        ("begun", "expected"),
        [(DEFAULT_STORE, (True, False)), (AUDIT, (False, True))],
    )
    async def test_the_sink_sees_the_transaction_of_the_store_declaring_the_scope(
        self, stores: _Stores, begun: StoreKey, expected: tuple[bool, bool]
    ) -> None:
        sink = stores.elevation_sink()
        async with stores.joined_execution():
            await stores.begin_transaction(begun)
            seen = (
                sink.in_transaction(frozenset({"editor"})),
                sink.in_transaction(frozenset({"reviewer"})),
            )

        assert seen == expected

    async def test_the_sink_refuses_a_gather_child(self, stores: _Stores) -> None:
        sink = stores.elevation_sink()

        async def child() -> bool:
            return sink.in_transaction(frozenset({"reviewer"}))

        async with stores.joined_execution():
            pending = asyncio.gather(child())
            with pytest.raises(ScopeOwnershipError, match="task other than"):
                await pending


class _NewRow(Command, frozen=True):
    name: str


class _RowUpdate(Command, frozen=True):
    name: str


_OPERATIONS = {
    "get_by_id": lambda repo: repo.get_by_id(1),
    "count": lambda repo: repo.count(),
    "list_paginated": lambda repo: repo.list_paginated(make(PageParams, page=1, limit=5)),
    "create": lambda repo: repo.create(make(_NewRow, name="b")),
    "create_many": lambda repo: repo.create_many([make(_NewRow, name="b")]),
    "update": lambda repo: repo.update(1, make(_RowUpdate, name="c")),
    "delete": lambda repo: repo.delete(1),
}


class TestRepositoryWriteIntent:
    @pytest.mark.parametrize(
        ("operation", "writes"),
        [
            ("get_by_id", False),
            ("count", False),
            ("list_paginated", False),
            ("create", True),
            ("create_many", True),
            ("update", True),
            ("delete", True),
        ],
    )
    async def test_only_a_write_marks_the_participant(
        self, rows: SQLAlchemyRepository[_Row, int], operation: str, writes: bool
    ) -> None:
        await rows.create(make(_NewRow, name="a"))
        coordinator = OrderedCommits(
            {DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(rows.session_manager)}
        )

        async with (
            InvocationScope.open(coordinator) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE)),
        ):
            await _OPERATIONS[operation](rows)
            wrote = scope.participants[DEFAULT_STORE].wrote

        assert wrote is writes


class TestWithSessionScope:
    """A custom method declares its write intent (T079)."""

    async def test_a_caller_supplied_session_is_an_unexpected_keyword(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        async with stores.audit.session() as session:
            with pytest.raises(TypeError, match="unexpected keyword argument 'session'"):
                await audit_rows.insert_raw(ROW_VALUE, session=session)

    async def test_a_custom_write_to_an_undeclared_store_is_refused_and_persists_nothing(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE)),
        ):
            with pytest.raises(UndeclaredStoreWrite, match="'audit'"):
                await audit_rows.insert_raw("outside")

        assert await audit_rows.count() == 0

    async def test_a_custom_write_to_a_joined_store_rolls_back_with_the_invocation(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        with pytest.raises(_InvocationFailed):
            await audit_rows.write_joined(stores, failure=_InvocationFailed())

        assert await audit_rows.count() == 0

    async def test_a_custom_write_to_a_joined_store_is_recorded_for_the_commit_order(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        async with stores.joined_execution() as scope:
            await audit_rows.insert_raw("joined")
            wrote = scope.participants[AUDIT].wrote

        assert (wrote, await audit_rows.count()) == (True, 1)

    async def test_a_custom_read_of_an_undeclared_store_runs_in_a_session_of_its_own(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        await audit_rows.insert_raw("before")

        async with (
            InvocationScope.open(stores.coordinator()) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE)),
        ):
            counted = await audit_rows.count_raw()
            enlisted = AUDIT in scope.participants

        assert (counted, enlisted) == (1, False)


class TestOperationSession:
    """Raw SQL runs in the session its operation would run in as a repository's.

    What it shares with a repository's operations is covered by
    :class:`TestWithSessionScope`.
    """

    @pytest.mark.parametrize("write", [True, False])
    async def test_an_enlisted_store_yields_its_participant_s_session_and_records_a_write(
        self, stores: _Stores, audit_rows: _AuditRows, write: bool
    ) -> None:
        async with stores.joined_execution() as scope:
            async with stores.audit.operation_session(write=write) as session:
                joined = session is stores.audit.active_session
            wrote = scope.participants[AUDIT].wrote

        assert (joined, wrote) == (True, write)

    async def test_a_read_only_execution_reads_in_a_transaction_of_its_own(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        await audit_rows.insert_raw("before")

        async with stores.read_only_execution() as scope:
            async with stores.audit.operation_session(write=False) as session:
                counted = (await session.execute(_COUNT)).scalar_one()
            enlisted = AUDIT in scope.participants

        assert (counted, enlisted) == (1, False)

    async def test_a_read_only_execution_refuses_a_write_before_any_connection_is_used(
        self, stores: _Stores, audit_rows: _AuditRows
    ) -> None:
        checkouts = audit_rows.record_checkouts()

        async with stores.read_only_execution():
            with pytest.raises(UndeclaredStoreWrite, match="'audit'"):
                await audit_rows.operation_insert("refused")

        assert checkouts == []

    @pytest.mark.parametrize(
        "audit_execution",
        ["outside", "read_only"],
        indirect=True,
        ids=["standalone", "read-only-execution"],
    )
    async def test_a_read_that_writes_persists_nothing(
        self,
        audit_rows: _AuditRows,
        audit_execution: AbstractAsyncContextManager[object],
    ) -> None:
        async with audit_execution:
            await audit_rows.operation_insert("declared a read", write=False)

        assert await audit_rows.count() == 0

    async def test_an_instance_a_read_loaded_stays_usable_after_its_session(
        self, audit_rows: _AuditRows
    ) -> None:
        await audit_rows.insert_raw("kept")

        instance = await audit_rows.first_instance()

        assert instance.name == "kept"

    async def test_outside_an_invocation_it_persists_nothing_on_error(
        self, stores: _Stores, audit_rows: _AuditRows, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def write_then_fail() -> None:
            async with stores.audit.operation_session(write=True) as session:
                await session.execute(_INSERT, {"name": "failed"})
                raise _InvocationFailed

        with pytest.raises(_InvocationFailed):
            await write_then_fail()

        assert await audit_rows.count() == 0
        assert CapturedLog(caplog).exception_types(
            SqlalchemyEvent.OPERATION_SESSION_ROLLED_BACK
        ) == [_InvocationFailed]

    async def test_a_cancelled_write_persists_nothing_and_returns_its_connection(
        self,
        tmp_path: Path,
        session_manager_at: SessionManagerAt,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        url = f"sqlite+aiosqlite:///{tmp_path / 'audit.db'}"
        manager = session_manager_at(url, store=AUDIT)
        try:
            rows = await _AuditRows.over(manager, ephemeral_cursor_codec)
            pool = manager.engine.sync_engine.pool
            assert isinstance(pool, QueuePool)
            started = asyncio.Event()

            async def write_then_wait() -> None:
                async with manager.operation_session(write=True) as session:
                    await session.execute(_INSERT, {"name": "cancelled"})
                    started.set()
                    await asyncio.Event().wait()

            task = asyncio.create_task(write_then_wait())
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            checked_out = pool.checkedout()

            assert (checked_out, await rows.count()) == (0, 0)
        finally:
            await manager.close()


class TestIntegrityViolation:
    """A refused constraint leaves the session as loom's error, named without row values."""

    @pytest.mark.parametrize(
        "audit_execution", ["outside", "joined"], indirect=True, ids=["own-session", "joined"]
    )
    async def test_a_custom_write_of_a_taken_unique_value_raises_conflict(
        self,
        audit_rows: _AuditRows,
        audit_execution: AbstractAsyncContextManager[object],
    ) -> None:
        await audit_rows.insert_raw(ROW_VALUE)

        with pytest.raises(Conflict):
            async with audit_execution:
                await audit_rows.insert_raw(ROW_VALUE)

    async def test_the_rollback_log_names_the_conflict_without_driver_text(
        self, audit_rows: _AuditRows, caplog: pytest.LogCaptureFixture
    ) -> None:
        await audit_rows.create(make(_NewRow, name=ROW_VALUE))

        with pytest.raises(Conflict):
            await audit_rows.create(make(_NewRow, name=ROW_VALUE))

        logged = CapturedLog(caplog).exception_types(SqlalchemyEvent.OPERATION_SESSION_ROLLED_BACK)
        assert logged == [Conflict]
        assert ROW_VALUE not in caplog.text
        assert "INSERT INTO" not in caplog.text


class TestCloseAfterRollback:
    """Close drops the connection only of a transaction its rollback left open."""

    @pytest.mark.parametrize(
        ("failure", "rollback_timeout", "invalidations"),
        [
            pytest.param(None, ROLLBACK_TIMEOUT_S, 0, id="committed"),
            pytest.param(_InvocationFailed(), ROLLBACK_TIMEOUT_S, 0, id="rolled-back"),
            pytest.param(_InvocationFailed(), 0.0, 1, id="rollback-out-of-time"),
        ],
    )
    async def test_only_a_transaction_left_open_is_invalidated(
        self,
        stores: _Stores,
        audit_rows: _AuditRows,
        monkeypatch: pytest.MonkeyPatch,
        failure: _InvocationFailed | None,
        rollback_timeout: float,
        invalidations: int,
    ) -> None:
        invalidated: list[AsyncSession] = []
        invalidate = AsyncSession.invalidate

        async def _spy(session: AsyncSession) -> None:
            invalidated.append(session)
            await invalidate(session)

        monkeypatch.setattr(AsyncSession, "invalidate", _spy)

        with suppress(_InvocationFailed):
            await audit_rows.write_joined(
                stores, failure=failure, rollback_timeout=rollback_timeout
            )

        assert len(invalidated) == invalidations
