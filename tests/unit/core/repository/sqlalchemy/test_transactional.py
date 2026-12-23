from __future__ import annotations

from functools import partial
from typing import Any

import pytest
from sqlalchemy import DateTime  # noqa: F401

from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.scope import InvocationScope
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make

from ...conftest import RecordingSession
from .conftest import RepositoryWithTransactionalMethod, ServiceWithoutSessionManager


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


class _NestedService:
    def __init__(self, session_manager: Any) -> None:
        self.session_manager = session_manager

    @transactional
    async def inner(self) -> str:
        return "inner"

    @transactional
    async def outer(self) -> str:
        return await self.inner()


class TestTransactionalDecorator:
    async def test_a_partial_is_logged_by_its_function_name(
        self, mock_session_manager: Any, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def run(owner: _NestedService) -> None: ...

        caplog.set_level("INFO")
        await transactional(partial(run))(_NestedService(mock_session_manager))
        assert vars(caplog.records[-1])[SqlalchemyKey.METHOD] == "run"

    async def test_a_joined_call_is_logged_by_its_owner_and_method(
        self, mock_session_manager: Any, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level("DEBUG")
        await _NestedService(mock_session_manager).outer()
        assert [
            (vars(record)[SqlalchemyKey.OWNER], vars(record)[SqlalchemyKey.METHOD])
            for record in caplog.records
            if record.msg == SqlalchemyEvent.TRANSACTION_SESSION_REUSED
        ] == [("_NestedService", "inner")]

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
        self,
        mock_session_manager: Any,
        session_double: RecordingSession,
    ) -> None:
        service = _NestedService(mock_session_manager)

        result = await service.outer()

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


class _ServiceProbingItsRepository:
    """Service that asks its repository whether the session is the caller's."""

    def __init__(self, session_manager: Any, repository: Any) -> None:
        self.session_manager = session_manager
        self.repository = repository
        self.inside: bool | None = None

    @transactional
    async def execute(self) -> None:
        self.inside = self.repository.has_caller_scoped_session()


class TestCallerScopedSessionProbe:
    """The probe a wrapper reads before detaching a read into its own task."""

    async def test_it_reports_the_session_the_decorator_binds(
        self, mock_session_manager: Any, dummy_model: type, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repository = SQLAlchemyRepository(
            mock_session_manager, dummy_model, cursor_codec=ephemeral_cursor_codec
        )
        service = _ServiceProbingItsRepository(mock_session_manager, repository)

        assert repository.has_caller_scoped_session() is False

        await service.execute()

        assert service.inside is True

    async def test_the_binding_does_not_leak_past_the_transaction(
        self, mock_session_manager: Any, dummy_model: type, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repository = SQLAlchemyRepository(
            mock_session_manager, dummy_model, cursor_codec=ephemeral_cursor_codec
        )
        service = _ServiceProbingItsRepository(mock_session_manager, repository)

        await service.execute()

        assert repository.has_caller_scoped_session() is False
