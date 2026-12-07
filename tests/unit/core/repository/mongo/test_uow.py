"""``MongoUnitOfWork``: no-op by default, session + transaction when configured."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, cast

import pytest
from pymongo import AsyncMongoClient
from pymongo.errors import ConnectionFailure, OperationFailure, PyMongoError

import loom.stores.mongo.uow as uow_module
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import CursorCodec
from loom.core.stores.uow.abc import UowEvent
from loom.core.stores.uow.coordinator import (
    InvocationOutcome,
    OrderedCommits,
    Participant,
    PhysicalStore,
    RolledBack,
    Uncertain,
)
from loom.core.stores.uow.scope import current_scope
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWorkFactory

from ._fake import FakeMongoClient
from .doubles import Article, ArticleCreate

pytestmark = pytest.mark.asyncio

_UNKNOWN_COMMIT = "UnknownTransactionCommitResult"


class _WriteFailed(RuntimeError):
    pass


def _transactional(client: FakeMongoClient) -> MongoUnitOfWorkFactory:
    # The fake stands in for the nominal driver client.
    return MongoUnitOfWorkFactory.transactional(
        cast(AsyncMongoClient[Any], client), store=DEFAULT_STORE
    )


def _sessions(client: FakeMongoClient) -> MongoSessions:
    return MongoSessions(cast(AsyncMongoClient[Any], client), store=DEFAULT_STORE)


class TestWithoutTransactions:
    async def test_opens_no_session(self) -> None:
        client = FakeMongoClient()
        factory = MongoUnitOfWorkFactory.without_transactions()

        async with factory.create():
            assert _sessions(client).active_session is None

        assert client.sessions == []
        assert client.committed == 0

    async def test_repository_writes_without_a_session(
        self, repository_for_client: Callable[[FakeMongoClient], MongoRepository[Article, str]]
    ) -> None:
        client = FakeMongoClient()
        factory = MongoUnitOfWorkFactory.without_transactions()
        repository = repository_for_client(client)

        async with factory.create():
            await repository.create(ArticleCreate(slug="a", title="A"))

        assert client.collection("articles").last_session is None
        assert "a" in client.collection("articles").documents

    async def test_exception_propagates_and_nothing_is_aborted(self) -> None:
        client = FakeMongoClient()
        factory = MongoUnitOfWorkFactory.without_transactions()
        uow = factory.create()

        with pytest.raises(_WriteFailed):
            async with uow:
                raise _WriteFailed()

        assert client.aborted == 0

    async def test_leaves_the_active_session_untouched(self) -> None:
        """A no-op unit of work inside a transactional one does not hide its session."""
        client = FakeMongoClient()
        sessions = _sessions(client)

        async with _transactional(client).create():
            outer = sessions.active_session
            async with MongoUnitOfWorkFactory.without_transactions().create():
                assert sessions.active_session is outer
            assert sessions.active_session is outer


class TestTransactional:
    async def test_commits_on_clean_exit_and_ends_the_session(self) -> None:
        client = FakeMongoClient()

        async with _transactional(client).create():
            session = client.sessions[0]
            assert _sessions(client).active_session is cast(Any, session)
            assert session.in_transaction is True

        assert client.committed == 1
        assert client.aborted == 0
        assert session.ended is True
        assert current_scope() is None

    async def test_aborts_on_exception_and_ends_the_session(self) -> None:
        client = FakeMongoClient()
        uow = _transactional(client).create()

        with pytest.raises(_WriteFailed):
            async with uow:
                raise _WriteFailed()

        assert client.aborted == 1
        assert client.committed == 0
        assert client.sessions[0].ended is True
        assert current_scope() is None

    async def test_repository_call_inside_the_unit_of_work_uses_its_session(
        self, repository_for_client: Callable[[FakeMongoClient], MongoRepository[Article, str]]
    ) -> None:
        client = FakeMongoClient()
        repository = repository_for_client(client)

        async with _transactional(client).create():
            await repository.create(ArticleCreate(slug="a", title="A"))

        assert client.collection("articles").last_session is client.sessions[0]

    async def test_second_write_failing_hides_the_first(
        self, repository_for_client: Callable[[FakeMongoClient], MongoRepository[Article, str]]
    ) -> None:
        """US2 s4: two writes, the second fails, neither is visible."""
        client = FakeMongoClient()
        repository = repository_for_client(client)
        uow = _transactional(client).create()
        payload = ArticleCreate(slug="a", title="A")
        error = _WriteFailed()

        with pytest.raises(_WriteFailed):
            async with uow:
                await repository.create(payload)
                raise error

        assert client.aborted == 1
        assert await repository.get_by_id("a") is None

    async def test_the_scope_is_unpublished_even_when_abort_fails(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = FakeMongoClient()
        client.abort_error = ConnectionError("replica set gone")
        uow = _transactional(client).create()

        with (
            caplog.at_level(logging.ERROR, logger=uow_module.__name__),
            pytest.raises(_WriteFailed),
        ):
            async with uow:
                raise _WriteFailed()

        assert current_scope() is None
        assert client.sessions[0].ended is True
        assert UowEvent.ROLLBACK_FAILED in caplog.text

    @pytest.mark.parametrize(
        ("interruption", "after_session_opens", "raised"),
        [
            pytest.param(
                {"start_transaction_error": ConnectionError("not a replica set")},
                lambda task: None,
                ConnectionError,
                id="start fails",
            ),
            pytest.param(
                {"start_gate": asyncio.Event()},
                asyncio.Task.cancel,
                asyncio.CancelledError,
                id="cancelled while starting",
            ),
        ],
    )
    async def test_session_is_ended_when_begin_does_not_complete(
        self,
        mongo_client: FakeMongoClient,
        interruption: dict[str, object],
        after_session_opens: Callable[[asyncio.Task[None]], object],
        raised: type[BaseException],
    ) -> None:
        vars(mongo_client).update(interruption)
        uow = _transactional(mongo_client).create()

        async def run() -> None:
            async with uow:
                raise AssertionError("body must not run")

        task = asyncio.create_task(run())
        while not mongo_client.sessions:
            await asyncio.sleep(0)
        after_session_opens(task)
        with pytest.raises(raised):
            await task

        assert (len(mongo_client.sessions), mongo_client.sessions[0].ended) == (1, True)
        assert current_scope() is None

    async def test_end_session_failure_keeps_the_use_case_exception(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = FakeMongoClient()
        client.end_error = ConnectionError("session gone")
        uow = _transactional(client).create()

        with (
            caplog.at_level(logging.ERROR, logger=uow_module.__name__),
            pytest.raises(_WriteFailed),
        ):
            async with uow:
                raise _WriteFailed()

        assert current_scope() is None
        assert UowEvent.CLOSE_FAILED in caplog.text

    async def test_commit_failure_ends_the_session_without_a_second_abort(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """US1 s2: pymongo marks the transaction itself; no ``InvalidOperation`` follows."""
        client = FakeMongoClient()
        client.commit_error = ConnectionError("commit lost")
        uow = _transactional(client).create()

        with (
            caplog.at_level(logging.ERROR, logger=uow_module.__name__),
            pytest.raises(ConnectionError, match="commit lost"),
        ):
            async with uow:
                pass

        assert client.aborted == 0
        assert client.sessions[0].ended is True
        assert current_scope() is None
        assert UowEvent.ROLLBACK_FAILED not in caplog.text
        assert "InvalidOperation" not in caplog.text

    async def test_a_second_cancellation_waits_for_the_abort_then_ends_the_session(
        self,
    ) -> None:
        """The coordinator runs the abort to completion; the scope is unpublished in the task."""
        client = FakeMongoClient()
        client.abort_gate = asyncio.Event()
        uow = _transactional(client).create()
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
        task.cancel()  # cuts the body: the abort starts and blocks on the gate
        await asyncio.sleep(0.01)
        task.cancel()  # arrives while the abort is in flight
        await asyncio.sleep(0)
        assert not task.done()

        client.abort_gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert observed == [True]
        assert client.aborted == 1
        assert client.sessions[0].ended is True

    async def test_begin_twice_is_refused(self) -> None:
        client = FakeMongoClient()
        uow = _transactional(client).create()
        await uow.begin()

        with pytest.raises(RuntimeError, match="begin"):
            await uow.begin()

        await uow.rollback()

    async def test_commit_before_begin_is_refused(self) -> None:
        uow = _transactional(FakeMongoClient()).create()

        with pytest.raises(RuntimeError, match="begin"):
            await uow.commit()

    async def test_units_of_work_are_independent(self) -> None:
        client = FakeMongoClient()
        factory = _transactional(client)

        sessions = _sessions(client)
        async with factory.create():
            first = sessions.active_session
        async with factory.create():
            second = sessions.active_session

        assert first is not second
        assert len(client.sessions) == 2


class TestCallerScopedSessionProbe:
    """The capability a wrapper reads before detaching a read into its own task.

    A coalesced read runs in its own task and outlives the caller that started
    it; inside the unit of work's transaction that session is closed by the
    caller's teardown and holds writes nobody else may see.
    """

    async def test_it_reports_the_session_the_unit_of_work_publishes(
        self, repository_for_client: Callable[[FakeMongoClient], MongoRepository[Article, str]]
    ) -> None:
        client = FakeMongoClient()
        repository = repository_for_client(client)
        factory = _transactional(client)

        assert repository.has_caller_scoped_session() is False

        async with factory.create():
            assert repository.has_caller_scoped_session() is True

        assert repository.has_caller_scoped_session() is False

    async def test_without_transactions_no_session_is_reported(
        self, repository_for_client: Callable[[FakeMongoClient], MongoRepository[Article, str]]
    ) -> None:
        client = FakeMongoClient()
        repository = repository_for_client(client)
        factory = MongoUnitOfWorkFactory.without_transactions()

        async with factory.create():
            assert repository.has_caller_scoped_session() is False

    async def test_a_repository_with_the_default_provider_never_reports_one(
        self, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        client = FakeMongoClient()
        repository = MongoRepository(
            Article, client.collection("articles"), cursor_codec=ephemeral_cursor_codec
        )
        factory = _transactional(client)

        async with factory.create():
            assert repository.has_caller_scoped_session() is False


def _unit_of_work(client: FakeMongoClient) -> uow_module.MongoUnitOfWork:
    return uow_module.MongoUnitOfWork(cast(AsyncMongoClient[Any], client), DEFAULT_STORE)


class TestPhased:
    """The phase-by-phase surface the ordered-commits coordinator drives."""

    async def test_owner_is_the_client(self) -> None:
        client = FakeMongoClient()

        assert _unit_of_work(client).owner is client

    async def test_physical_names_the_seed_addresses_sorted(self) -> None:
        physical = _unit_of_work(FakeMongoClient()).physical

        assert physical == PhysicalStore(backend="mongo", target="mongo-a:27017,mongo-b:27018")

    async def test_physical_of_a_real_unconnected_client_carries_no_credentials(self) -> None:
        client: AsyncMongoClient[Any] = AsyncMongoClient(
            "mongodb://user:secret@db:27017/?replicaSet=rs0", connect=False
        )
        try:
            physical = uow_module.MongoUnitOfWork(client, DEFAULT_STORE).physical
        finally:
            await client.close()

        assert physical.target == "db:27017"

    async def test_flush_before_begin_is_refused(self) -> None:
        uow = _unit_of_work(FakeMongoClient())

        with pytest.raises(RuntimeError, match=r"flush\(\) called before begin"):
            await uow.flush()

    async def test_flush_commits_nothing(self) -> None:
        client = FakeMongoClient()
        uow = _unit_of_work(client)
        await uow.begin()

        await uow.flush()

        assert client.committed == 0
        await uow.close()

    async def test_close_ends_the_session(self) -> None:
        client = FakeMongoClient()
        uow = _unit_of_work(client)
        await uow.begin()

        await uow.close()

        assert client.sessions[0].ended is True

    async def test_close_releases_the_session(self) -> None:
        uow = _unit_of_work(FakeMongoClient())
        await uow.begin()

        await uow.close()

        assert uow.session is None

    async def test_a_failure_to_end_the_session_is_logged_and_the_session_released(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = FakeMongoClient()
        client.end_error = ConnectionError("end lost")
        uow = _unit_of_work(client)
        await uow.begin()

        with caplog.at_level(logging.ERROR, logger=uow_module.__name__):
            await uow.close()

        assert uow.session is None
        assert UowEvent.CLOSE_FAILED in caplog.text

    async def test_a_cancelled_close_still_ends_the_session(self) -> None:
        client = FakeMongoClient()
        client.end_gate = asyncio.Event()
        uow = _unit_of_work(client)
        observed: list[bool] = []

        async def close() -> None:
            await uow.begin()
            try:
                await uow.close()
            finally:
                observed.append(uow.session is None)

        task = asyncio.create_task(close())
        while not client.sessions:
            await asyncio.sleep(0)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        client.end_gate.set()
        await asyncio.sleep(0)

        assert (observed, client.sessions[0].ended) == ([True], True)

    async def test_rollback_before_a_commit_aborts(self) -> None:
        client = FakeMongoClient()
        uow = _unit_of_work(client)
        await uow.begin()

        await uow.rollback()

        assert client.aborted == 1
        await uow.close()

    async def test_rollback_after_a_failed_commit_sends_no_abort(self) -> None:
        client = FakeMongoClient()
        client.commit_error = ConnectionError("commit lost")
        uow = _unit_of_work(client)
        await uow.begin()
        with pytest.raises(ConnectionError):
            await uow.commit()

        await uow.rollback()

        assert client.aborted == 0
        await uow.close()

    async def test_a_unit_of_work_begun_again_after_a_failed_commit_aborts(self) -> None:
        client = FakeMongoClient()
        client.commit_error = OperationFailure("write conflict", code=112)
        uow = _unit_of_work(client)
        await uow.begin()
        with pytest.raises(OperationFailure):
            await uow.commit()
        await uow.close()
        await uow.begin()

        await uow.rollback()

        assert client.aborted == 1
        await uow.close()

    async def test_rollback_before_begin_is_refused(self) -> None:
        uow = _unit_of_work(FakeMongoClient())

        with pytest.raises(RuntimeError, match=r"rollback\(\) called before begin"):
            await uow.rollback()

    async def test_a_failed_commit_through_the_coordinator_is_rolled_back_without_an_abort(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """One store behaves as ``__aexit__`` does: no abort follows a failed commit.

        A defined failure: an ``OperationFailure`` without the
        ``UnknownTransactionCommitResult`` label, so the commit did not land.
        """
        client = FakeMongoClient()
        client.commit_error = OperationFailure("write conflict", code=112)
        coordinator = OrderedCommits({DEFAULT_STORE: _transactional(client)})
        scope = _Scope()
        await coordinator.enlist(scope, DEFAULT_STORE)

        with caplog.at_level(logging.ERROR):
            outcome = await coordinator.finish(scope, None)

        assert outcome.stores == (RolledBack(DEFAULT_STORE, client.commit_error),)
        assert client.aborted == 0
        assert client.sessions[0].ended is True
        assert UowEvent.ROLLBACK_FAILED not in caplog.text

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(
                ConnectionFailure("ack lost", error_labels=[_UNKNOWN_COMMIT]), id="connection"
            ),
            pytest.param(
                OperationFailure(
                    "waiting for replication timed out",
                    code=64,
                    details={"errorLabels": [_UNKNOWN_COMMIT]},
                ),
                id="write-concern",
            ),
        ],
    )
    async def test_a_commit_of_unknown_result_is_uncertain_without_an_abort(
        self, error: PyMongoError
    ) -> None:
        client = FakeMongoClient()
        client.commit_error = error
        coordinator = OrderedCommits({DEFAULT_STORE: _transactional(client)})
        scope = _Scope()
        await coordinator.enlist(scope, DEFAULT_STORE)

        outcome = await coordinator.finish(scope, None)

        assert outcome.stores == (Uncertain(DEFAULT_STORE, error),)
        assert client.aborted == 0


@dataclass
class _Scope:
    participants: dict[StoreKey, Participant] = field(default_factory=dict)
    closed: bool = False
    outcome: InvocationOutcome | None = None
