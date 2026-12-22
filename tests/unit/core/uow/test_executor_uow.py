"""Unit tests for UseCaseExecutor UoW lifecycle integration."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.engine.executor import UseCaseExecutor
from loom.core.stores.uow.scope import InvocationScope
from loom.core.use_case.markers import LoadById
from loom.core.use_case.use_case import UseCase

from .conftest import RecordingUnitOfWorkFactory


class RecordingRepository:
    """A repository that records the lookups it answers with one entity."""

    def __init__(self, entity: object) -> None:
        self._entity = entity
        self.lookups: list[tuple[str, str]] = []

    async def get_by_id(self, obj_id: str, profile: str = "default") -> object:
        self.lookups.append((obj_id, profile))
        return self._entity


class _SimpleUC(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class _FailingUC(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        raise RuntimeError("intentional failure")


class _NestingUC(UseCase[Any, str]):
    """Runs ``_SimpleUC`` through the same executor from inside its own execution."""

    def __init__(self, executor: UseCaseExecutor) -> None:
        self._executor = executor

    async def execute(self, **kwargs: Any) -> str:
        return await self._executor.execute(_SimpleUC())


class Entity:
    """An entity a use case loads by id."""


class LoadEntity(UseCase[Any, str]):
    async def execute(
        self, entity_id: str, entity: Entity = LoadById(Entity, by="entity_id")
    ) -> str:
        return "ok"


class LoadEntityDetail(UseCase[Any, str]):
    async def execute(
        self,
        entity_id: str,
        entity: Entity = LoadById(Entity, by="entity_id", profile="detail"),
    ) -> str:
        return "ok"


class TestExecutorUnitOfWork:
    async def test_no_uow_factory_runs_without_transaction(
        self, executor_without_stores: UseCaseExecutor
    ) -> None:
        result = await executor_without_stores.execute(_SimpleUC())

        assert result == "ok"

    async def test_uow_factory_creates_uow_per_execution(
        self, executor: UseCaseExecutor, uow_factory: RecordingUnitOfWorkFactory
    ) -> None:
        await executor.execute(_SimpleUC())

        assert len(uow_factory.created) == 1

    async def test_uow_entered_through_the_context_manager_protocol(
        self, executor: UseCaseExecutor, uow_factory: RecordingUnitOfWorkFactory
    ) -> None:
        """FR-001: the executor never calls ``begin`` itself."""
        await executor.execute(_SimpleUC())

        assert uow_factory.created[0].calls == ["enter", "exit"]

    async def test_uow_exited_cleanly_on_success(
        self, executor: UseCaseExecutor, uow_factory: RecordingUnitOfWorkFactory
    ) -> None:
        """FR-001: a clean ``__aexit__`` is the commit; the executor calls no method."""
        await executor.execute(_SimpleUC())

        (uow,) = uow_factory.created
        assert (uow.exits, uow.calls) == ([(None, None, None)], ["enter", "exit"])

    async def test_uow_exited_with_the_error_on_failure(
        self, executor: UseCaseExecutor, uow_factory: RecordingUnitOfWorkFactory
    ) -> None:
        """FR-001: the failure reaches ``__aexit__``; the adapter decides the rollback."""
        failing = _FailingUC()

        with pytest.raises(RuntimeError, match="intentional") as info:
            await executor.execute(failing)

        (uow,) = uow_factory.created
        assert ([(exc_type, exc_val) for exc_type, exc_val, _ in uow.exits], uow.calls) == (
            [(RuntimeError, info.value)],
            ["enter", "exit"],
        )


class TestNestedExecutionUnitOfWork:
    async def test_nested_execution_does_not_open_second_uow(
        self, executor: UseCaseExecutor, uow_factory: RecordingUnitOfWorkFactory
    ) -> None:
        await executor.execute(_NestingUC(executor))

        assert len(uow_factory.created) == 1

    async def test_nested_execution_does_not_commit(
        self, executor: UseCaseExecutor, uow_factory: RecordingUnitOfWorkFactory
    ) -> None:
        await executor.execute(_NestingUC(executor))

        assert uow_factory.created[0].exits == [(None, None, None)]

    async def test_no_scope_is_published_after_execution(self, executor: UseCaseExecutor) -> None:
        await executor.execute(_SimpleUC())

        assert InvocationScope.find_current() is None

    async def test_no_scope_is_published_after_failed_execution(
        self, executor: UseCaseExecutor
    ) -> None:
        failing = _FailingUC()

        with pytest.raises(RuntimeError):
            await executor.execute(failing)

        assert InvocationScope.find_current() is None


class TestLoadProfilePassedToRepo:
    @pytest.mark.parametrize(
        ("use_case", "lookup"),
        [
            pytest.param(LoadEntity, ("42", "default"), id="default-profile"),
            pytest.param(LoadEntityDetail, ("42", "detail"), id="custom-profile"),
        ],
    )
    async def test_the_load_profile_is_passed_to_the_repository(
        self,
        executor_without_stores: UseCaseExecutor,
        use_case: type[UseCase[Any, str]],
        lookup: tuple[str, str],
    ) -> None:
        repo = RecordingRepository(Entity())

        await executor_without_stores.execute(
            use_case(), params={"entity_id": "42"}, dependencies={Entity: repo}
        )

        assert repo.lookups == [lookup]
