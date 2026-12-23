from __future__ import annotations

from functools import partial
from typing import Any

import pytest
from sqlalchemy import DateTime  # noqa: F401

from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.scope import InvocationScope
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make

from ...conftest import RecordingSession
from .conftest import (
    NestedService,
    RepositoryWithTransactionalMethod,
    ServiceProbingItsRepository,
    ServiceWithoutSessionManager,
)


class _ServiceWithTransaction:
    def __init__(self, session_manager: Any) -> None:
        self.session_manager = session_manager
        self.committed_events: list[tuple[MutationEvent, ...]] = []

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.committed_events.append(events)

    @transactional
    async def execute(self) -> str:
        scope = InvocationScope.find_current()
        assert scope is not None
        scope.collect_mutation(
            lambda: make(MutationEvent, entity="incident", op="update", ids=(1,))
        )
        return "ok"


class TestTransactionalDecorator:
    async def test_a_partial_is_logged_by_its_function_name(
        self, nested_service: NestedService, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def run(owner: NestedService) -> None: ...

        caplog.set_level("INFO")
        await transactional(partial(run))(nested_service)
        assert vars(caplog.records[-1])[SqlalchemyKey.METHOD] == "run"

    async def test_a_joined_call_is_logged_by_its_owner_and_method(
        self, nested_service: NestedService, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level("DEBUG")
        await nested_service.outer()
        assert [
            (vars(record)[SqlalchemyKey.OWNER], vars(record)[SqlalchemyKey.METHOD])
            for record in caplog.records
            if record.msg == SqlalchemyEvent.TRANSACTION_SESSION_REUSED
        ] == [("NestedService", "inner")]

    async def test_transaction_commit_and_post_commit_hook(
        self,
        mock_session_manager: Any,
        session_double: RecordingSession,
    ) -> None:
        service = _ServiceWithTransaction(mock_session_manager)

        result = await service.execute()

        assert result == "ok"
        assert session_double.count("commit") == 1
        assert session_double.count("rollback") == 0
        assert len(service.committed_events) == 1

    async def test_plain_unit_of_work_does_not_collect_mutations(
        self, mock_session_manager: Any
    ) -> None:
        async with SQLAlchemyUnitOfWork(mock_session_manager):
            scope = InvocationScope.find_current()
            assert scope is not None
            scope.collect_mutation(lambda: pytest.fail("disabled collector built an event"))

            assert scope.mutations is None

    async def test_nested_transaction_reuses_same_session(
        self, nested_service: NestedService, session_double: RecordingSession
    ) -> None:
        result = await nested_service.outer()

        assert result == "inner"
        assert session_double.count("commit") == 1


class TestTransactionalOwnerContract:
    """The decorator refuses owners it cannot honour, before any session opens."""

    async def test_repository_owner_is_rejected(
        self, repository_owner: RepositoryWithTransactionalMethod, session_double: RecordingSession
    ) -> None:
        with pytest.raises(TypeError) as excinfo:
            await repository_owner.execute()

        message = str(excinfo.value)
        assert "@transactional" in message
        assert "not repository methods" in message
        assert session_double.count("commit") == 0

    async def test_owner_without_session_manager_is_rejected(
        self, owner_without_session_manager: ServiceWithoutSessionManager
    ) -> None:
        with pytest.raises(TypeError) as excinfo:
            await owner_without_session_manager.execute()

        message = str(excinfo.value)
        assert "ServiceWithoutSessionManager" in message
        assert "session_manager" in message


class TestCallerScopedSessionProbe:
    """The probe a wrapper reads before detaching a read into its own task."""

    async def test_it_reports_the_session_the_decorator_binds(
        self, probing_service: ServiceProbingItsRepository
    ) -> None:
        assert probing_service.repository.has_caller_scoped_session() is False

        await probing_service.execute()

        assert probing_service.inside is True

    async def test_the_binding_does_not_leak_past_the_transaction(
        self, probing_service: ServiceProbingItsRepository
    ) -> None:
        await probing_service.execute()

        assert probing_service.repository.has_caller_scoped_session() is False
