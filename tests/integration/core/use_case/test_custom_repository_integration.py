from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Protocol, cast

import pytest

from loom.core.bootstrap import create_kernel
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.compilable import Compilable
from loom.core.engine.executor import UseCaseExecutor
from loom.core.response import Response
from loom.core.stores.repository import RepositoryBuildContext, repository_for
from loom.core.use_case.use_case import UseCase
from loom.testing import make
from tests.integration.fake_repo.product.jobs import GetProductIdByNameJob
from tests.integration.fake_repo.product.model import Product
from tests.integration.fake_repo.product.repository import ProductRepository
from tests.integration.fake_repo.product.use_cases import (
    CreateProductUseCase,
    FindProductByNameUseCase,
)
from tests.integration.support.logical_repo_fixtures import (
    GetTaskViewUseCase,
    TaskView,
    TaskViewRepository,
)

from ._doubles import SQLRepositoryModuleFactory


class _Cfg:
    env: str = "test"


class BuilderTaskView(Response, frozen=True, kw_only=True):  # type: ignore[misc]
    task_id: str
    state: str


class BuilderTaskViewRepo(Protocol):
    async def get_by_id(
        self,
        obj_id: str,
        profile: str = "default",
    ) -> BuilderTaskView | None: ...


@dataclass(frozen=True)
class _TaskRepoSettings:
    state: str


@repository_for(
    BuilderTaskView, builder=lambda context: context.repository_type.from_context(context)
)
class _BuilderTaskViewRepository(BuilderTaskViewRepo):
    @classmethod
    def from_context(cls, context: RepositoryBuildContext) -> _BuilderTaskViewRepository:
        assert context.container is not None
        return cls(context.container.resolve(_TaskRepoSettings))

    def __init__(self, settings: _TaskRepoSettings) -> None:
        self._settings = settings

    async def get_by_id(
        self,
        obj_id: str,
        profile: str = "default",
    ) -> BuilderTaskView | None:
        _ = profile
        return await asyncio.sleep(
            0,
            result=make(BuilderTaskView, task_id=obj_id, state=self._settings.state),
        )


class GetBuilderTaskViewUseCase(
    UseCase[BuilderTaskView, BuilderTaskView | None, BuilderTaskViewRepo]
):
    async def execute(self, task_id: str) -> BuilderTaskView | None:
        return await self.main_repo.get_by_id(task_id)


def _use_cases(*items: type[Any]) -> tuple[type[Compilable], ...]:
    return cast(tuple[type[Compilable], ...], items)


class TestCustomRepositoryIntegration:
    @pytest.mark.asyncio
    async def test_main_repo_uses_registered_custom_repository(
        self,
        sql_repository_module: SQLRepositoryModuleFactory,
    ) -> None:
        result = create_kernel(
            config=_Cfg(),
            use_cases=_use_cases(CreateProductUseCase),
            modules=[sql_repository_module(models=(Product,))],
        )
        executor = UseCaseExecutor(result.compiler)

        use_case = result.factory.build(CreateProductUseCase)

        assert isinstance(use_case.main_repo, ProductRepository)

        created = await executor.execute(
            use_case,
            payload={"name": "  keyboard  ", "price": 120.0},
        )

        assert created.name == "keyboard"

    @pytest.mark.asyncio
    async def test_use_case_constructor_contract_resolves_custom_repository(
        self,
        sql_repository_module: SQLRepositoryModuleFactory,
    ) -> None:
        result = create_kernel(
            config=_Cfg(),
            use_cases=_use_cases(CreateProductUseCase, FindProductByNameUseCase),
            modules=[sql_repository_module(models=(Product,))],
        )
        executor = UseCaseExecutor(result.compiler)

        await executor.execute(
            result.factory.build(CreateProductUseCase),
            payload={"name": "Desk", "price": 55.0},
        )

        use_case = result.factory.build(FindProductByNameUseCase)
        found = await executor.execute(use_case, params={"name": "  desk  "})

        assert isinstance(use_case._product_repo, ProductRepository)
        assert found is not None
        assert found.name == "Desk"

    @pytest.mark.asyncio
    async def test_job_constructor_contract_resolves_custom_repository(
        self,
        sql_repository_module: SQLRepositoryModuleFactory,
    ) -> None:
        result = create_kernel(
            config=_Cfg(),
            use_cases=_use_cases(CreateProductUseCase, GetProductIdByNameJob),
            modules=[sql_repository_module(models=(Product,))],
        )
        executor = UseCaseExecutor(result.compiler)

        await executor.execute(
            result.factory.build(CreateProductUseCase),
            payload={"name": "Mouse", "price": 25.0},
        )

        job = result.factory.build(GetProductIdByNameJob)
        product_id = await executor.execute(job, params={"name": "mouse"})

        assert isinstance(job._product_repo, ProductRepository)
        assert product_id == 1

    @pytest.mark.asyncio
    async def test_main_repo_can_resolve_custom_repository_for_non_base_model(
        self,
        sql_repository_module: SQLRepositoryModuleFactory,
    ) -> None:
        result = create_kernel(
            config=_Cfg(),
            use_cases=[GetTaskViewUseCase],
            modules=[sql_repository_module(logical_models=(TaskView,))],
        )
        executor = UseCaseExecutor(result.compiler)

        use_case = result.factory.build(GetTaskViewUseCase)
        found = await executor.execute(use_case, params={"task_id": "t-1"})

        assert isinstance(use_case.main_repo, TaskViewRepository)
        assert found is not None
        assert found.state == "done"

    @pytest.mark.asyncio
    async def test_main_repo_builder_can_resolve_custom_repository_dependencies(
        self,
        sql_repository_module: SQLRepositoryModuleFactory,
    ) -> None:
        register_repositories = sql_repository_module(logical_models=(BuilderTaskView,))

        def register(container: LoomContainer) -> None:
            container.register(
                _TaskRepoSettings,
                lambda: make(_TaskRepoSettings, state="from-builder"),
                scope=Scope.APPLICATION,
            )
            register_repositories(container)

        result = create_kernel(
            config=_Cfg(),
            use_cases=[GetBuilderTaskViewUseCase],
            modules=[register],
        )
        executor = UseCaseExecutor(result.compiler)

        use_case = result.factory.build(GetBuilderTaskViewUseCase)
        found = await executor.execute(use_case, params={"task_id": "t-2"})

        assert isinstance(use_case.main_repo, _BuilderTaskViewRepository)
        assert found is not None
        assert found.state == "from-builder"
