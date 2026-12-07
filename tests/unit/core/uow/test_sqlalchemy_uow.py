"""Unit tests for SQLAlchemyUnitOfWork using a mocked SessionManager."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError, InterfaceError, OperationalError

from loom.core.concurrency import run_to_completion
from loom.core.errors import Conflict, StoresNotCommittedError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.abc import UnitOfWork, UnitOfWorkFactory, UowEvent
from loom.core.stores.uow.alone import single_store
from loom.core.stores.uow.coordinator import InvocationOutcome, PhysicalStore, RolledBack, Uncertain
from loom.core.stores.uow.scope import current_scope
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork, SQLAlchemyUnitOfWorkFactory
from tests.helpers.driver_errors import sqlite_integrity_error

from ..conftest import RecordingSession, RecordingSessionManager, make_session
from .conftest import SessionPair


async def _close(uow: SQLAlchemyUnitOfWork) -> None:
    """Close a hand-driven unit of work the documented way: through ``__aexit__``."""
    await uow.__aexit__(RuntimeError, RuntimeError("test cleanup"), None)


# ---------------------------------------------------------------------------
# Protocol conformance
# ---------------------------------------------------------------------------


class TestSqlAlchemyUnitOfWorkSession:
    def test_sqlalchemy_uow_satisfies_protocol(self) -> None:
        sm = RecordingSessionManager(make_session())
        uow = SQLAlchemyUnitOfWork(sm)
        assert isinstance(uow, UnitOfWork)

    def test_sqlalchemy_uow_factory_satisfies_protocol(self) -> None:
        sm = RecordingSessionManager(make_session())
        factory = SQLAlchemyUnitOfWorkFactory(sm)
        assert isinstance(factory, UnitOfWorkFactory)

    async def test_begin_opens_session(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)

        await uow.begin()
        assert uow._session is session
        await _close(uow)

    async def test_commit_calls_session_commit(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)

        await uow.begin()
        await uow.commit()
        assert session.count("commit") == 1
        await _close(uow)

    async def test_rollback_calls_session_rollback(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)

        await uow.begin()
        await uow.rollback()
        assert session.count("rollback") == 1
        await _close(uow)

    async def test_begin_before_commit_raises(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)

        with pytest.raises(RuntimeError, match="before begin"):
            await uow.commit()

    async def test_begin_before_rollback_raises(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)

        with pytest.raises(RuntimeError, match="before begin"):
            await uow.rollback()

    async def test_begin_twice_raises(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)

        await uow.begin()
        with pytest.raises(RuntimeError, match="called twice"):
            await uow.begin()
        await _close(uow)


# ---------------------------------------------------------------------------
# Context manager — the unit of work is the participant of its store
# ---------------------------------------------------------------------------


def _participant_session(sm: Any) -> object:
    scope = current_scope()
    assert scope is not None
    return scope.participants[sm.store].handle


class TestSqlAlchemyUnitOfWorkContextManager:
    async def test_the_context_manager_makes_its_session_the_participant_of_its_store(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)

        async with SQLAlchemyUnitOfWork(sm):
            assert _participant_session(sm) is session

    async def test_the_context_manager_unpublishes_its_scope_on_a_clean_exit(self) -> None:
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(make_session()))

        async with uow:
            pass

        assert current_scope() is None

    async def test_the_context_manager_unpublishes_its_scope_when_the_block_raises(self) -> None:
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(make_session()))

        with pytest.raises(ValueError, match="test error"):
            async with uow:
                raise ValueError("test error")

        assert current_scope() is None

    async def test_context_manager_commits_on_success(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)

        async with SQLAlchemyUnitOfWork(sm):
            pass

        assert session.count("commit") == 1
        assert session.count("rollback") == 0

    async def test_context_manager_rolls_back_on_exception(self) -> None:
        session = make_session()
        sm = RecordingSessionManager(session)

        uow = SQLAlchemyUnitOfWork(sm)
        with pytest.raises(RuntimeError):
            async with uow:
                raise RuntimeError("oops")

        assert session.count("rollback") == 1
        assert session.count("commit") == 0

    async def test_commit_failure_rolls_back_then_closes(self) -> None:
        session = make_session()
        session.fail_on("commit", RuntimeError("commit failed"))
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]

        with pytest.raises(RuntimeError, match="commit failed"):
            async with uow:
                pass

        assert session.count("rollback") == 1
        assert sm.exits == 1
        assert current_scope() is None

    async def test_close_failure_on_the_rollback_path_keeps_the_business_error(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        session = make_session()
        sm = RecordingSessionManager(session, exit_error=ConnectionError("pool gone"))
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]

        with (
            caplog.at_level(logging.ERROR, logger=SQLAlchemyUnitOfWork.__module__),
            pytest.raises(RuntimeError, match="business"),
        ):
            async with uow:
                raise RuntimeError("business")

        assert session.count("rollback") == 1
        assert sm.exits == 1
        assert UowEvent.CLOSE_FAILED in caplog.text
        assert current_scope() is None

    async def test_close_failure_after_commit_is_logged_not_raised(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The write committed: reporting an error would tell the caller it did not."""
        session = make_session()
        sm = RecordingSessionManager(session, exit_error=ConnectionError("pool gone"))
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]

        with caplog.at_level(logging.ERROR):
            async with uow:
                pass

        assert session.count("commit") == 1
        assert UowEvent.CLOSE_FAILED in caplog.text
        assert current_scope() is None

        assert session.count("commit") == 1
        assert current_scope() is None

    async def test_a_second_cancellation_waits_for_the_rollback_then_closes(self) -> None:
        """The coordinator runs the rollback to completion; the scope is unpublished in the task."""
        started = asyncio.Event()
        release = asyncio.Event()
        rolled_back = False

        async def _blocking_rollback() -> None:
            nonlocal rolled_back
            started.set()
            await release.wait()
            rolled_back = True

        session = make_session()
        session.run_on("rollback", _blocking_rollback)
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]
        entered = asyncio.Event()
        observed: list[bool] = []

        async def run() -> None:
            try:
                async with uow:
                    entered.set()
                    await asyncio.Event().wait()
            finally:
                observed.append(current_scope() is None)  # the task's own context

        task = asyncio.create_task(run())
        await entered.wait()
        task.cancel()  # cuts the body: the rollback starts and blocks on ``release``
        await started.wait()
        task.cancel()  # arrives while the rollback is in flight
        await asyncio.sleep(0)
        assert not task.done()

        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert observed == [True]
        assert rolled_back
        assert sm.exits == 1


class TestRollbackFailure:
    """The connection died before the rollback could run: the caller's error survives."""

    async def test_rollback_failure_still_closes_and_keeps_the_business_error(
        self, broken_rollback: SessionPair, caplog: pytest.LogCaptureFixture
    ) -> None:
        uow = SQLAlchemyUnitOfWork(broken_rollback.manager)  # type: ignore[arg-type]

        with (
            caplog.at_level(logging.ERROR, logger=SQLAlchemyUnitOfWork.__module__),
            pytest.raises(ValueError, match="business"),
        ):
            async with uow:
                raise ValueError("business")

        assert broken_rollback.session.count("rollback") == 1
        assert broken_rollback.manager.exits == 1
        assert UowEvent.ROLLBACK_FAILED in caplog.text
        assert current_scope() is None


# ---------------------------------------------------------------------------
# Phased surface (driven by the ordered-commits coordinator)
# ---------------------------------------------------------------------------


class TestSqlAlchemyCommitFailure:
    @pytest.mark.parametrize(
        ("step", "error", "outcome"),
        [
            pytest.param(
                "commit", OperationalError("COMMIT", None, OSError()), Uncertain, id="operational"
            ),
            pytest.param(
                "commit", InterfaceError("COMMIT", None, OSError()), Uncertain, id="interface"
            ),
            pytest.param(
                "commit",
                DBAPIError("COMMIT", None, OSError(), connection_invalidated=True),
                Uncertain,
                id="invalidated",
            ),
            pytest.param("commit", TimeoutError(), Uncertain, id="timeout"),
            pytest.param("commit", ConnectionResetError(), Uncertain, id="transport"),
            pytest.param(
                "flush",
                OperationalError("INSERT", None, OSError()),
                RolledBack,
                id="flush-operational",
            ),
        ],
    )
    async def test_a_failed_commit_is_classified_and_the_caller_gets_the_driver_error(
        self, step: str, error: Exception, outcome: type[Uncertain | RolledBack]
    ) -> None:
        """An uncertain one wrapped in the non-retryable ``StoresNotCommittedError`` (T101)."""
        session = make_session()
        session.fail_on(step, error)
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(session))  # type: ignore[arg-type]
        raised_type = StoresNotCommittedError if outcome is Uncertain else type(error)

        with pytest.raises(raised_type) as raised:
            async with single_store(DEFAULT_STORE, uow) as scope:
                pass

        assert (raised.value.__cause__ if outcome is Uncertain else raised.value) is error
        assert scope.outcome == InvocationOutcome((outcome(DEFAULT_STORE, error),))
        assert session.count("invalidate") == (outcome is Uncertain)

    @pytest.mark.parametrize("step", ["flush", "commit"])
    async def test_a_refused_constraint_rolls_back_as_a_conflict(self, step: str) -> None:
        session = make_session()
        session.fail_on(
            step, IntegrityError("", None, sqlite_integrity_error("SQLITE_CONSTRAINT_UNIQUE"))
        )
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(session))  # type: ignore[arg-type]

        with pytest.raises(Conflict) as raised:
            async with single_store(DEFAULT_STORE, uow) as scope:
                pass

        assert scope.outcome == InvocationOutcome((RolledBack(DEFAULT_STORE, raised.value),))

    async def test_a_failing_invalidate_leaves_the_commit_uncertain_with_its_own_error(
        self,
    ) -> None:
        error = OperationalError("COMMIT", None, OSError())
        session = make_session()
        session.fail_on("commit", error)
        session.fail_on("invalidate", OSError("socket gone"))
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(session))  # type: ignore[arg-type]

        with pytest.raises(StoresNotCommittedError) as raised:
            async with single_store(DEFAULT_STORE, uow) as scope:
                pass

        assert raised.value.__cause__ is error
        assert scope.outcome == InvocationOutcome((Uncertain(DEFAULT_STORE, error),))


class TestPhased:
    def test_owner_is_the_session_manager(self) -> None:
        sm = RecordingSessionManager(make_session())

        assert SQLAlchemyUnitOfWork(sm).owner is sm

    def test_physical_names_the_url_without_credentials(self) -> None:
        sm = RecordingSessionManager(make_session())
        sm.engine.url = make_url("postgresql+asyncpg://loom:secret@db:5432/app")

        physical = SQLAlchemyUnitOfWork(sm).physical

        assert physical == PhysicalStore(
            backend="sqlalchemy", target="postgresql+asyncpg://db:5432/app"
        )

    async def test_flush_flushes_the_session(self) -> None:
        session = make_session()
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(session))
        await uow.begin()

        await uow.flush()

        assert session.count("flush") == 1
        await uow.close()

    async def test_flush_before_begin_is_refused(self) -> None:
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(make_session()))

        with pytest.raises(RuntimeError, match=r"flush\(\) called before begin"):
            await uow.flush()

    async def test_close_exits_the_session(self) -> None:
        sm = RecordingSessionManager(make_session())
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]
        await uow.begin()

        await uow.close()

        assert sm.exits == 1

    async def test_close_releases_the_session(self) -> None:
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(make_session()))
        await uow.begin()

        await uow.close()

        assert uow.session is None

    @pytest.mark.parametrize(("still_open", "invalidations"), [(True, 1), (False, 0)])
    async def test_close_invalidates_only_a_transaction_its_rollback_left_open(
        self, still_open: bool, invalidations: int
    ) -> None:
        session = make_session()
        session.is_in_transaction = still_open
        uow = SQLAlchemyUnitOfWork(RecordingSessionManager(session))
        await uow.begin()
        rollback = uow.rollback()
        with pytest.raises(TimeoutError):
            await run_to_completion(rollback, timeout=0)

        await uow.close()

        assert (session.count("rollback"), session.count("invalidate")) == (0, invalidations)

    async def test_a_failure_to_close_still_releases_the_session_and_propagates(self) -> None:
        sm = RecordingSessionManager(make_session(), exit_error=ConnectionError("pool gone"))
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]
        await uow.begin()

        with pytest.raises(ConnectionError, match="pool gone"):
            await uow.close()

        assert uow.session is None

    async def test_a_cancelled_close_still_exits_the_session(self) -> None:
        gate = asyncio.Event()
        sm = _GatedSessionManager(make_session(), gate)
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]
        observed: list[bool] = []

        async def close() -> None:
            await uow.begin()
            try:
                await uow.close()
            finally:
                observed.append(uow.session is None)

        task = asyncio.create_task(close())
        await sm.exiting.wait()
        task.cancel()
        await asyncio.sleep(0)
        pending = not task.done()
        gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert pending
        assert observed == [True]
        assert sm.exits == 1

    async def test_a_close_cancelled_while_invalidating_still_exits_the_session(
        self,
    ) -> None:
        gate, invalidating = asyncio.Event(), asyncio.Event()

        async def _invalidate() -> None:
            invalidating.set()
            await gate.wait()

        session = make_session()
        session.is_in_transaction = True
        session.run_on("invalidate", _invalidate)
        sm = RecordingSessionManager(session)
        uow = SQLAlchemyUnitOfWork(sm)  # type: ignore[arg-type]
        observed: list[bool] = []

        async def close() -> None:
            await uow.begin()
            try:
                await uow.close()
            finally:
                observed.append(uow.session is None)

        task = asyncio.create_task(close())
        await invalidating.wait()
        task.cancel()
        await asyncio.sleep(0)
        pending = not task.done()
        gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert pending
        assert observed == [True]
        assert sm.exits == 1


class _GatedSessionManager(RecordingSessionManager):
    """Session manager whose exit blocks on ``gate``; ``exiting`` is set when it starts."""

    def __init__(self, session: RecordingSession, gate: asyncio.Event) -> None:
        super().__init__(session)
        self._gate = gate
        self.exiting = asyncio.Event()

    async def __aexit__(self, *exc: object) -> None:
        self.exiting.set()
        await self._gate.wait()
        await super().__aexit__(*exc)


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


class TestSqlAlchemyUnitOfWorkFactory:
    def test_factory_create_returns_new_uow(self) -> None:
        sm = RecordingSessionManager(make_session())
        factory = SQLAlchemyUnitOfWorkFactory(sm)
        uow1 = factory.create()
        uow2 = factory.create()
        assert uow1 is not uow2

    def test_factory_create_returns_uow_with_same_session_manager(self) -> None:
        sm = RecordingSessionManager(make_session())
        factory = SQLAlchemyUnitOfWorkFactory(sm)
        uow = factory.create()
        assert isinstance(uow, SQLAlchemyUnitOfWork)
        assert uow._session_manager is sm
